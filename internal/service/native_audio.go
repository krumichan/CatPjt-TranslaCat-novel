package service

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
	"translacat/novel/internal/identifier"
	"translacat/novel/internal/narration"
)

const nativeAudioLease = 60 * time.Second

// nativeAsset は資産の状態と、特定の保存試行で確認したオブジェクトの属性を保持する。
type nativeAsset struct {
	State    string
	Attempts int
	Lease    int64
	Key      string
	Checksum string
	Bytes    int
	Duration float64
}

// nativeUpload は現在の原文の区間と照合する音声入力。Data は要求から復号したバイト列を持つ。
type nativeUpload struct {
	Revision    string `json:"revision"`
	Segment     string `json:"segmentId"`
	Index       int    `json:"partIndex"`
	Voice       string `json:"voice"`
	TextSHA     string `json:"textSha256"`
	Data        []byte `json:"audioBase64"`
	ContentType string `json:"contentType"`
}

// nativePlayback は表示中の版、区間、分割番号、言語と音声プロファイルを指定する。
type nativePlayback struct {
	Revision     string  `json:"revision"`
	Segment      string  `json:"segmentId"`
	Language     string  `json:"language"`
	Index        int     `json:"partIndex"`
	Target       *string `json:"targetLanguage"`
	Voice        string  `json:"voice"`
	BufferMs     int     `json:"bufferMs,omitempty"`
	Attempt      int     `json:"retryAttempt,omitempty"`
	AfterSegment string  `json:"afterSegmentId,omitempty"`
}

// nativeParts は発行前後で同一の SHA-256 と part identity を生成する。
func nativeParts(ep episode, source nativeSource, voice string) []part {
	parts := make([]part, 0, len(source.Segments))
	for _, segment := range source.Segments {
		if storyLength(segment.Plain) == 0 {
			continue
		}

		// 分割後の本文と音声条件でキーを固定し、準備時と再生時で同じオブジェクトを探せるようにする。
		for index, text := range narration.SpeechChunks(segment.Plain) {
			textHash := hash(text)
			key := hash(strings.Join([]string{ep.sourceKey(), "shared-audio", "ja", strconv.Itoa(index),
				textHash, voice + "-v1", preparedModel, "opus-24k-v1"}, "|"))
			parts = append(parts, part{Segment: segment.ID, Index: index, Text: text, TextHash: textHash, Identity: key})
		}
	}
	return parts
}

// nativeAssetFrom は音声行の状態・リース・保存された検証情報を読み出す。
// 列の並びは呼び出し元の照会と対応する。該当なしや列の読み取り失敗は sql.Row のエラーを返す。
func nativeAssetFrom(row *sql.Row) (nativeAsset, error) {
	var out nativeAsset
	err := row.Scan(&out.State, &out.Attempts, &out.Lease, &out.Key, &out.Checksum, &out.Bytes, &out.Duration)
	return out, err
}

const nativeAssetColumns = "state,attempts,lease_until,object_key,checksum_sha256,byte_size,duration_seconds"

// asset は指定された同一 identity に対応する永続予約を返す。
func (n *nativeNovel) asset(ctx context.Context, key string) (nativeAsset, error) {
	return nativeAssetFrom(n.db.QueryRowContext(ctx, "SELECT "+nativeAssetColumns+
		" FROM novel_go_audio_asset WHERE identity_hash=?", key))
}

// plan は BE 用 JWT を現在時刻で検証した後、Go 所有の原文と音声計画を返す。
func (n *nativeNovel) plan(ctx context.Context, auth http.Header, ep episode, voice string) (plan, error) {
	if _, denied := n.actor(ctx, auth.Get("Authorization")); denied != nil {
		return plan{}, denied
	}
	return n.audioPlan(ctx, ep, voice)
}

// audioPlan は保存済みの資産と明示発行済みの回を別々に表示する。
func (n *nativeNovel) audioPlan(ctx context.Context, ep episode, voice string) (plan, error) {
	if !narration.SharedVoice(voice) {
		return plan{}, &failure{400, "NOVEL_AUDIO_VOICE_INVALID", false}
	}
	source, err := n.sourceFor(ctx, ep)
	if err != nil {
		return plan{}, err
	}
	// 現在の原文から資産キーを生成してから保存状態を読む。各パートの READY と回全体の公開は別に返す。
	items := nativeParts(ep, source, voice)
	if len(items) > 0 {
		err = n.markReadyParts(ctx, items)
		if err != nil {
			return plan{}, err
		}
	}

	// 全パートが READY でも、別に管理する公開行が無ければ再生可とはしない。
	published, err := n.published(ctx, ep, source.Revision, voice)
	return plan{Revision: source.Revision, Parts: items, Published: published}, err
}

// markReadyParts は同じ回の既存資産を一度の問合せで照合し、元の再生順を維持する。
func (n *nativeNovel) markReadyParts(ctx context.Context, items []part) error {
	args := make([]any, len(items))
	for i := range items {
		args[i] = items[i].Identity
	}

	// 可変文字列はプレースホルダーだけで作り、識別子は SQL と別に渡す。
	rows, err := n.db.QueryContext(ctx, `SELECT identity_hash FROM novel_go_audio_asset
		WHERE state='READY' AND identity_hash IN (?`+strings.Repeat(",?", len(items)-1)+")", args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	ready := make(map[string]bool, len(items))
	for rows.Next() {
		var identity string
		if err := rows.Scan(&identity); err != nil {
			return err
		}
		ready[identity] = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for i := range items {
		items[i].Ready = ready[items[i].Identity]
	}
	return nil
}

// upload は共用 TTS の成功応答を、原文版・分割位置・音声で識別して保存する。
// 認証に失敗した場合は保存せず、手動準備と同じストレージ検証に通す。
func (n *nativeNovel) upload(ctx context.Context, auth http.Header, ep episode, revision, voice string, item part, data []byte) error {
	if _, denied := n.actor(ctx, auth.Get("Authorization")); denied != nil {
		return denied
	}

	// 認証が成功してから、原文と断片の識別情報を付けて共通の準備済み音声経路へ渡す。
	_, err := n.savePrepared(ctx, ep, nativeUpload{revision, item.Segment, item.Index, voice, item.TextHash, data, preparedFormat})
	return err
}

// reserveAudio は指定された資産を書ける試行を一件確保する。
// READY は再利用し、他の有効な試行があれば再試行できる 503 を返す。新しいキーはコミット後に使用する。
func (n *nativeNovel) reserveAudio(ctx context.Context, id string) (nativeAsset, error) {
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return nativeAsset{}, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT IGNORE INTO novel_go_audio_asset(identity_hash,state,attempts,lease_until,object_key,checksum_sha256,byte_size,duration_seconds)
		VALUES(?,'MISSING',0,0,'','',0,0)`, id)
	if err != nil {
		return nativeAsset{}, err
	}

	// 行を用意した後にロック付きで読み直す。同時に進んだ試行もここで確認してから次の番号を割り当てる。
	row, err := nativeAssetFrom(tx.QueryRowContext(ctx, "SELECT "+nativeAssetColumns+" FROM novel_go_audio_asset WHERE identity_hash=? FOR UPDATE", id))
	if err != nil {
		return nativeAsset{}, err
	}
	if row.State == "READY" {
		return row, tx.Commit()
	}
	if row.State == "UPLOADING" && row.Lease > time.Now().UnixMilli() {
		return nativeAsset{}, &failure{503, "NOVEL_AUDIO_PREPARATION_BUSY", true}
	}
	// 既存の READY と有効なリースを除いた後、試行ごとのキーを作る。古いアップロードが同じ物理キーを上書きしない。
	row.Attempts++
	row.Key = "novel/audio/v1/" + id + "/" + strconv.Itoa(row.Attempts) + ".ogg"
	row.Lease = time.Now().Add(nativeAudioLease).UnixMilli()
	row.State = "UPLOADING"
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_audio_asset SET state=?,attempts=?,lease_until=?,object_key=?
		WHERE identity_hash=?`, row.State, row.Attempts, row.Lease, row.Key, id)
	if err != nil {
		return nativeAsset{}, err
	}
	return row, tx.Commit()
}

// savePrepared は現在リビジョン、CRC、内容ハッシュと attempt を確認してから READY を確定する。
func (n *nativeNovel) savePrepared(ctx context.Context, ep episode, in nativeUpload) (map[string]string, error) {
	if !narration.SharedVoice(in.Voice) {
		return nil, &failure{400, "NOVEL_AUDIO_VOICE_INVALID", false}
	}
	if in.ContentType != preparedFormat {
		return nil, &failure{422, "AUDIO_PREPARATION_FORMAT_INVALID", false}
	}

	// 受け入れる音声条件を絞った後、要求の版・区間・本文ハッシュが現在の原文を指すか確認する。
	source, err := n.sourceFor(ctx, ep)
	if err != nil {
		return nil, err
	}
	if source.Revision != in.Revision {
		return nil, &failure{409, "SOURCE_REVISION_CHANGED", false}
	}
	items := nativeParts(ep, source, in.Voice)
	index := partPosition(items, in.Segment, in.Index)
	if index < 0 {
		return nil, &failure{404, "SEGMENT_NOT_FOUND", false}
	}
	item := items[index]
	if item.TextHash != in.TextSHA {
		return nil, &failure{409, "AUDIO_PREPARATION_TEXT_CHANGED", false}
	}
	// 現在の原文に対応する入力だけを Opus として検証し、形式不正の要求には書き込みリースを発行しない。
	duration, valid := narration.OpusDuration(in.Data)
	if !valid {
		return nil, &failure{422, "AUDIO_PREPARATION_OPUS_INVALID", false}
	}

	// すでに成功した同一 identity は再保存せず、永続ストアの整合性だけを確かめる。
	asset, err := n.reserveAudio(ctx, item.Identity)
	if err != nil {
		return nil, err
	}
	if asset.State == "READY" {
		if _, err = n.verifyAsset(ctx, item.Identity, asset); err != nil {
			return nil, err
		}
		return map[string]string{"identity": item.Identity, "cacheDisposition": "shared-hit"}, nil
	}

	// 永続ストアへ書いた直後に読み戻す。実際に取得できる同じバイト列だけを READY の候補にする。
	if err = n.objects.Put(ctx, asset.Key, in.Data); err != nil {
		return nil, &failure{503, "NOVEL_AUDIO_STORE_UNAVAILABLE", true}
	}
	content, err := n.objects.Get(ctx, asset.Key)
	if err != nil || !bytes.Equal(content, in.Data) {
		return nil, &failure{503, "NOVEL_AUDIO_STORE_UNAVAILABLE", true}
	}

	// 保存中に原文が切り替わった場合や試行が交代した場合は、古いオブジェクトを READY にしない。
	res, err := n.db.ExecContext(ctx, `UPDATE novel_go_audio_asset SET state='READY',lease_until=0,
		checksum_sha256=?,byte_size=?,duration_seconds=? WHERE identity_hash=? AND attempts=? AND state='UPLOADING'
		AND EXISTS(SELECT 1 FROM novel_go_source_current WHERE source_key=? AND revision=?)`,
		hash(string(in.Data)), len(in.Data), duration, item.Identity, asset.Attempts, ep.sourceKey(), in.Revision)
	if err != nil {
		return nil, err
	}
	count, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	if count != 1 {
		return nil, &failure{409, "SOURCE_REVISION_CHANGED", false}
	}
	return map[string]string{"identity": item.Identity, "cacheDisposition": "shared-prepared"}, nil
}

// verifyAsset は R2 と同じキーのファイルからチェックサム、サイズを照合する。
func (n *nativeNovel) verifyAsset(ctx context.Context, id string, row nativeAsset) ([]byte, error) {
	content, err := n.objects.Get(ctx, row.Key)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, &failure{503, "NOVEL_AUDIO_STORE_UNAVAILABLE", true}
	}
	// 消失・破損は確認した試行の READY だけを解除する。一時的なストア障害や後続の試行には適用しない。
	if err != nil || len(content) != row.Bytes || hash(string(content)) != row.Checksum {
		_, writeErr := n.db.ExecContext(ctx, `UPDATE novel_go_audio_asset SET state='MISSING'
			WHERE identity_hash=? AND attempts=? AND state='READY'`, id, row.Attempts)
		if writeErr != nil {
			return nil, writeErr
		}
		return nil, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
	}
	return content, nil
}

// published は回・改訂・音声の組に公開記録があるか調べる。
// 記録がなければ false と nil、照会に失敗すれば false とエラーを返す。
func (n *nativeNovel) published(ctx context.Context, ep episode, revision, voice string) (bool, error) {
	var row int
	err := n.db.QueryRowContext(ctx, `SELECT 1 FROM novel_go_audio_publication WHERE source_key=? AND revision=? AND voice=?`,
		ep.sourceKey(), revision, voice).Scan(&row)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// publishAudio は指定された現在版の全区間が準備済みなら、同じ音声プロファイルの公開を記録する。
// 古い版や不足する区間は 409 を返す。すでに同じ版を公開している場合にも呼び出せる。
func (n *nativeNovel) publishAudio(ctx context.Context, ep episode, revision, voice string) (bool, error) {
	current, err := n.audioPlan(ctx, ep, voice)
	if err != nil {
		return false, err
	}
	if current.Revision != revision {
		return false, &failure{409, "SOURCE_REVISION_CHANGED", false}
	}
	if len(current.Parts) == 0 {
		return false, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
	}

	// DB の公開取引を開く前に、重複しない資産をストアから読み戻して試行番号を記録する。
	checked := make(map[string]int)
	for _, item := range current.Parts {
		if _, ok := checked[item.Identity]; ok {
			continue
		}
		row, err := n.asset(ctx, item.Identity)
		if errors.Is(err, sql.ErrNoRows) || err == nil && row.State != "READY" {
			return false, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
		}
		if err != nil {
			return false, err
		}
		if _, err = n.verifyAsset(ctx, item.Identity, row); err != nil {
			return false, err
		}
		checked[item.Identity] = row.Attempts
	}

	// 読み取った revision をロックし、検証途中の上書きや欠損を公開フラグに反映しない。
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var latest string
	err = tx.QueryRowContext(ctx, `SELECT revision FROM novel_go_source_current WHERE source_key=? FOR UPDATE`, ep.sourceKey()).Scan(&latest)
	if err != nil {
		return false, err
	}
	if latest != revision {
		return false, &failure{409, "SOURCE_REVISION_CHANGED", false}
	}

	// 原文の版をロックした後、読み戻したときと同じ試行が READY か確認してから公開行を挿入する。
	for id, attempt := range checked {
		var state string
		err = tx.QueryRowContext(ctx, `SELECT state FROM novel_go_audio_asset WHERE identity_hash=? AND attempts=?`, id, attempt).Scan(&state)
		if errors.Is(err, sql.ErrNoRows) || err == nil && state != "READY" {
			return false, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
		}
		if err != nil {
			return false, err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT IGNORE INTO novel_go_audio_publication(source_key,revision,voice) VALUES(?,?,?)`, ep.sourceKey(), revision, voice)
	if err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// playback は現在版の日本語 Opus 一片を返す。共用 TTS が設定されたときだけ不足分を作成する。
// 版の変更と一時ストレージ障害はそのまま返し、別の本文や形式で合成しない。
func (n *nativeNovel) playback(ctx context.Context, auth http.Header, ep episode, in nativePlayback) (map[string]any, error) {
	if !narration.SharedVoice(in.Voice) {
		return nil, &failure{400, "NOVEL_AUDIO_VOICE_INVALID", false}
	}
	if in.Language != "ja" {
		return nil, &failure{400, "NOVEL_AUDIO_VOICE_LANGUAGE_INVALID", false}
	}
	if in.Index < 0 || in.Index > 4095 || !routeID.MatchString(in.Segment) {
		return nil, &failure{400, "NOVEL_REQUEST_INVALID", false}
	}
	source, err := n.sourceFor(ctx, ep)
	if err != nil {
		return nil, err
	}
	if source.Revision != in.Revision {
		return nil, &failure{409, "SOURCE_REVISION_CHANGED", false}
	}

	// 現在版の本文から有効な分割範囲を求める。公開状態と別に、不正な区間や番号を区別する。
	segments := 0
	for _, s := range source.Segments {
		if s.ID == in.Segment {
			segments = len(narration.SpeechChunks(s.Plain))
			break
		}
	}
	if segments == 0 {
		return nil, &failure{404, "SEGMENT_NOT_FOUND", false}
	}
	if in.Index >= segments {
		return nil, &failure{400, "AUDIO_PART_INVALID", false}
	}

	// 版と分割を確定した後に公開状態を調べる。READY の資産でも公開前にはストアから配信しない。
	show, err := n.published(ctx, ep, in.Revision, in.Voice)
	if err != nil {
		return nil, err
	}
	if !show && n.preparer == nil {
		return nil, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
	}
	items := nativeParts(ep, source, in.Voice)
	pos := partPosition(items, in.Segment, in.Index)
	if pos < 0 {
		return nil, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
	}
	item := items[pos]
	var predecessor *part
	if in.AfterSegment != "" {
		// 先の合成は、同じ原文・音声で直前の単一 part を指定した場合だけ許可する。
		if n.preparer == nil || pos == 0 || in.Index != 0 || items[pos-1].Index != 0 || items[pos-1].Segment != in.AfterSegment {
			return nil, &failure{409, "NOVEL_AUDIO_READ_AHEAD_UNAVAILABLE", false}
		}
		predecessor = &items[pos-1]
	}

	row, data, err := n.playableAsset(ctx, item)
	disposition := "shared-hit"
	fresh := false
	timings := map[string]any{}
	var missing *failure
	if n.preparer != nil && errors.As(err, &missing) && missing.code == "NOVEL_QWEN_AUDIO_NOT_PREPARED" {
		if predecessor != nil {
			// 直前の保存を待つ時間は、この片そのものの取得時間と区別する。
			start := time.Now()
			if err := n.waitForReadAheadPredecessor(ctx, predecessor.Identity); err != nil {
				return nil, err
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			timings["predecessorWaitMs"] = time.Since(start).Milliseconds()
		}

		// 先行準備と同じ冪等キー・合成枠を共有し、保存後に通常のチェックサム検証を通す。
		var prepared preparedAudio
		prepared, err = n.preparer.obtain(ctx, auth, ep, preparationRequest{
			Revision: in.Revision, Voice: in.Voice, BufferMs: in.BufferMs, Attempt: in.Attempt,
		}, item)
		if err == nil {
			row, data, err = n.playableAsset(ctx, item)
			if prepared.disposition != "ready" {
				disposition = "GENERATED"
				fresh = prepared.fresh
			}
		}
	}
	if err != nil {
		return nil, err
	}
	reply := map[string]any{"revision": in.Revision, "segmentId": in.Segment, "language": "ja", "partIndex": in.Index,
		"partCount": segments, "audioBase64": data, "contentType": preparedFormat, "durationSeconds": row.Duration,
		"provider": "qwen", "model": preparedModel, "audioPolicyVersion": in.Voice + "-v1|" + preparedModel,
		"cacheDisposition": disposition, "traceId": identifier.NewID(), "timings": timings}
	// Novel の保存ミスだけでは TTS の再利用を判定できないため、現在の新規合成を別の項目で示す。
	if fresh {
		reply["freshSynthesis"] = true
	}
	return reply, nil
}

// waitForReadAheadPredecessor は先の要求が保存した資産だけを待ち、この要求から先の合成を作らない。
func (n *nativeNovel) waitForReadAheadPredecessor(ctx context.Context, identity string) error {
	// 遅い最初の合成を次の音声要求の通信期限に重ね続けない。期限内に準備できなければ通常取得へ戻す。
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if found, err := n.preparer.awaitExisting(waitCtx, identity); found {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			return nil
		}
		return &failure{409, "NOVEL_AUDIO_READ_AHEAD_UNAVAILABLE", false}
	}

	// 完了時に待機処理は消えるため、すでに保存済みなら資産の行で先行完了を確認する。
	row, err := n.asset(ctx, identity)
	if errors.Is(err, sql.ErrNoRows) || err == nil && row.State != "READY" {
		return &failure{409, "NOVEL_AUDIO_READ_AHEAD_UNAVAILABLE", false}
	}
	return err
}

// playableAsset は READY の資産だけを読み、欠損と一時的なストレージ障害を区別する。
func (n *nativeNovel) playableAsset(ctx context.Context, item part) (nativeAsset, []byte, error) {
	row, err := n.asset(ctx, item.Identity)
	if errors.Is(err, sql.ErrNoRows) || err == nil && row.State != "READY" {
		return row, nil, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
	}
	if err != nil {
		return row, nil, err
	}

	data, err := n.verifyAsset(ctx, item.Identity, row)
	return row, data, err
}
