package service

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
	"translacat/novel/internal/identifier"
	"translacat/novel/internal/narration"
)

type nativeAsset = narration.Asset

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
	Revision     string   `json:"revision"`
	Segment      string   `json:"segmentId"`
	Language     string   `json:"language"`
	Index        int      `json:"partIndex"`
	Target       *string  `json:"targetLanguage"`
	Voice        string   `json:"voice"`
	BufferMs     int      `json:"bufferMs,omitempty"`
	Attempt      *int     `json:"retryAttempt,omitempty"`
	AfterSegment string   `json:"afterSegmentId,omitempty"`
	BatchNext    []string `json:"batchNextSegmentIds,omitempty"`
}

// playbackRequest は試行番号の明示を検知する。省略した旧クライアントは同じ初回キーのまま完了を待つ。
func (in nativePlayback) playbackRequest() preparationRequest {
	request := preparationRequest{Revision: in.Revision, Voice: in.Voice, BufferMs: in.BufferMs}
	if in.Attempt != nil {
		request.Attempt = *in.Attempt
		request.poll = true
		request.batchNext = in.BatchNext
	}
	return request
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

// playbackParts は単一文の保存・再生で回全体を再分割せず、同じ生成規則で必要なキーだけを返す。
// 先読みでは空白行を取り除いた直前の文も含め、複数パートを飛び越えないようにする。
func playbackParts(ep episode, source nativeSource, voice, segment string, withPrevious bool) []part {
	for i := range source.Segments {
		if source.Segments[i].ID != segment {
			continue
		}

		start := i
		if withPrevious {
			for start > 0 {
				start--
				if storyLength(source.Segments[start].Plain) > 0 {
					break
				}
			}
		}
		source.Segments = source.Segments[start : i+1]
		return nativeParts(ep, source, voice)
	}
	return nil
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
		err = n.markReadyParts(ctx, source.Revision, items)
		if err != nil {
			return plan{}, err
		}
	}

	// 全パートが READY でも、別に管理する公開行が無ければ再生可とはしない。
	published, err := n.audioStore.Published(ctx, ep.sourceKey(), source.Revision, voice)
	return plan{Revision: source.Revision, Parts: items, Published: published}, err
}

// markReadyParts は既存資産の準備状態を計画に反映し、再生順を維持する。
func (n *nativeNovel) markReadyParts(ctx context.Context, revision string, items []part) error {
	identities := make([]string, 0, 2*len(items))
	for _, item := range items {
		identities = append(identities, item.Identity, item.joinedKey(revision))
	}

	// 保存済み状態を一度だけ取得し、計画上の各キーに結果を反映する。
	ready, err := n.audioStore.ReadyIdentities(ctx, identities)
	if err != nil {
		return err
	}
	for i := range items {
		items[i].Ready = ready[items[i].Identity]
		items[i].joinedReady = ready[identities[2*i+1]]
	}
	return nil
}

// verifiedPlayback は保存時の読み戻し結果。未配信の結合後続だけ同一利用者の初回取得まで短く保持する。
type verifiedPlayback struct {
	joined bool
	actor  int64
	asset  narration.PreparedAsset
	key    string
	data   []byte
}

// upload は管理用の準備要求を保存し、読み戻したバイト列を保持しない。
func (n *nativeNovel) upload(ctx context.Context, auth http.Header, ep episode, revision, voice string, item part, data []byte) error {
	_, err := n.uploadVerified(ctx, auth, ep, revision, voice, item, data)
	return err
}

// uploadVerified は保存時の権限を検証し、新しい試行を確定したときだけ読み戻し結果を返す。
func (n *nativeNovel) uploadVerified(
	ctx context.Context, auth http.Header, ep episode, revision, voice string, item part, data []byte,
) (*verifiedPlayback, error) {
	actor, denied := n.actor(ctx, auth.Get("Authorization"))
	if denied != nil {
		return nil, denied
	}

	// 先行した別の試行が READY の場合は、従来どおり配信時にオブジェクトを検証する。
	verified := &verifiedPlayback{actor: actor, joined: item.joined}
	in := nativeUpload{revision, item.Segment, item.Index, voice, item.TextHash, data, preparedFormat}
	_, err := n.persistPrepared(ctx, ep, in, verified)
	if err != nil || verified.data == nil {
		return nil, err
	}
	return verified, nil
}

// savePrepared は管理用のアップロードに従来の保存結果だけを返す。
func (n *nativeNovel) savePrepared(ctx context.Context, ep episode, in nativeUpload) (map[string]string, error) {
	return n.persistPrepared(ctx, ep, in, nil)
}

// persistPrepared は現在リビジョン、CRC、内容ハッシュと attempt を確認してから READY を確定する。
func (n *nativeNovel) persistPrepared(ctx context.Context, ep episode, in nativeUpload, verified *verifiedPlayback) (map[string]string, error) {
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
	items := playbackParts(ep, source, in.Voice, in.Segment, false)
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

	// クライアント指定のキーは受け付けず、検証済みの現在版から結合クリップの保存先を求める。
	if verified != nil && verified.joined {
		item.Identity = item.joinedKey(in.Revision)
	}

	// すでに成功した同一 identity は再保存せず、永続ストアの整合性だけを確かめる。
	asset, err := n.audioStore.Reserve(ctx, item.Identity)
	if errors.Is(err, narration.ErrAssetBusy) {
		return nil, &failure{503, "NOVEL_AUDIO_PREPARATION_BUSY", true}
	}
	if err != nil {
		return nil, err
	}
	if asset.State == "READY" {
		if _, err = n.verifyAsset(ctx, item.Identity, asset); err != nil {
			return nil, err
		}
		return map[string]string{"identity": item.Identity, "cacheDisposition": "shared-hit"}, nil
	}

	// 試行番号を固定し、同じ保存処理で確認した内容だけを再生用に渡す。
	prepared := narration.PreparedAsset{
		Identity: item.Identity, SourceKey: ep.sourceKey(), Revision: in.Revision,
		Attempt: asset.Attempts, Checksum: hash(string(in.Data)), Bytes: len(in.Data), Duration: duration,
	}
	if err := n.commitPrepared(ctx, prepared, asset.Key, in.Data, verified); err != nil {
		return nil, err
	}
	return map[string]string{"identity": item.Identity, "cacheDisposition": "shared-prepared"}, nil
}

// commitPrepared は書き込み後の全バイトを照合し、DB が同じ版・試行を確定した場合だけ結果を残す。
func (n *nativeNovel) commitPrepared(
	ctx context.Context, prepared narration.PreparedAsset, key string, data []byte, verified *verifiedPlayback,
) error {
	if err := n.objects.Put(ctx, key, data); err != nil {
		return &failure{503, "NOVEL_AUDIO_STORE_UNAVAILABLE", true}
	}
	content, err := n.objects.Get(ctx, key)
	if err != nil || !bytes.Equal(content, data) {
		return &failure{503, "NOVEL_AUDIO_STORE_UNAVAILABLE", true}
	}

	// DB の更新に失敗した場合は読み戻し済みでも配信しない。
	err = n.audioStore.MarkReady(ctx, prepared)
	if errors.Is(err, narration.ErrRevisionChanged) {
		return &failure{409, "SOURCE_REVISION_CHANGED", false}
	}
	if err == nil && verified != nil {
		verified.asset, verified.key, verified.data = prepared, key, content
	}
	return err
}

// verifyAsset は R2 と同じキーのファイルからチェックサム、サイズを照合する。
func (n *nativeNovel) verifyAsset(ctx context.Context, id string, row nativeAsset) ([]byte, error) {
	content, err := n.objects.Get(ctx, row.Key)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, &failure{503, "NOVEL_AUDIO_STORE_UNAVAILABLE", true}
	}
	// 消失・破損は確認した試行の READY だけを解除する。一時的なストア障害や後続の試行には適用しない。
	if err != nil || len(content) != row.Bytes || hash(string(content)) != row.Checksum {
		writeErr := n.audioStore.MarkMissing(ctx, id, row.Attempts)
		if writeErr != nil {
			return nil, writeErr
		}
		return nil, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
	}
	return content, nil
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
		row, err := n.audioStore.Get(ctx, item.Identity)
		if errors.Is(err, narration.ErrAssetMissing) || err == nil && row.State != "READY" {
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

	// 検証後に変わった原文や音声を公開しないよう、DB は読み取った試行と版を再確認する。
	published, err := n.audioStore.Publish(ctx, ep.sourceKey(), revision, voice, checked)
	switch {
	case errors.Is(err, narration.ErrRevisionChanged):
		return false, &failure{409, "SOURCE_REVISION_CHANGED", false}
	case errors.Is(err, narration.ErrAssetMissing):
		return false, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
	default:
		return published, err
	}
}

// playback は現在版の日本語 Opus 一片を返す。共用 TTS が設定されたときだけ不足分を作成する。
// 版の変更と一時ストレージ障害はそのまま返し、別の本文や形式で合成しない。
func (n *nativeNovel) playback(ctx context.Context, auth http.Header, ep episode, actor int64, in nativePlayback) (map[string]any, error) {
	started := time.Now()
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
	show, err := n.audioStore.Published(ctx, ep.sourceKey(), in.Revision, in.Voice)
	if err != nil {
		return nil, err
	}
	if !show && n.preparer == nil {
		return nil, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
	}
	items := playbackParts(ep, source, in.Voice, in.Segment, in.AfterSegment != "")
	pos := partPosition(items, in.Segment, in.Index)
	if pos < 0 {
		return nil, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
	}
	item := items[pos]
	var predecessor *part
	if in.AfterSegment != "" {
		// 隣接は原文で判定する。先頭 ID で待つ場合も直前の一文を必ず照合する。
		if n.preparer == nil || pos == 0 || in.Index != 0 || items[pos-1].Index != 0 {
			return nil, &failure{409, "NOVEL_AUDIO_READ_AHEAD_UNAVAILABLE", false}
		}
		predecessor = &items[pos-1]
	}

	// 単発の保存済み音声を優先し、未配信の後続は現在行を再検証してから渡す。
	timings := map[string]any{}
	request := in.playbackRequest()
	request.actor = actor
	if predecessor != nil && predecessor.Segment != in.AfterSegment {
		// 非隣接の ID は進行中の一括合成の先頭に限る。単なる既存音声を許可根拠としない。
		request.batchHead = in.AfterSegment
		if err := n.awaitBatchBoundary(ctx, &request, *predecessor, item); err != nil {
			return nil, err
		}
		timings["predecessorWaitMs"] = time.Since(started).Milliseconds()
	}
	row, data, err := n.listenerAsset(ctx, ep, actor, item, in, timings)
	disposition := "shared-hit"
	fresh := false
	var missing *failure
	if n.preparer != nil && errors.As(err, &missing) && missing.code == "NOVEL_QWEN_AUDIO_NOT_PREPARED" {
		if predecessor != nil && request.batchHead == "" {
			// 先行要求の待ち時間と今回の合成時間を分けて計測する。
			start := time.Now()
			if err := n.awaitPlayback(ctx, &request, *predecessor, item); err != nil {
				return nil, err
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			timings["predecessorWaitMs"] = time.Since(start).Milliseconds()
		}

		// 先行準備と同じ冪等キー・合成枠を共有し、保存後に通常のチェックサム検証を通す。
		var prepared preparedAudio
		timings["beforeObtainMs"] = time.Since(started).Milliseconds()
		prepared, err = n.preparer.obtain(ctx, auth, ep, request, item)
		if err == nil {
			timings["obtainDoneMs"] = time.Since(started).Milliseconds()
			row, data, err = n.playbackAfterUpload(ctx, ep, actor, in.Revision, item, prepared.verified)
			if prepared.batchSize > 1 {
				timings["batchSize"] = prepared.batchSize
				timings["batchCharacters"] = prepared.batchCharacters
				timings["batchPosition"] = prepared.batchPosition
			}
			if prepared.disposition != "ready" {
				disposition = "GENERATED"
				fresh = prepared.fresh
			}
		}
	}
	if err != nil {
		return nil, err
	}
	timings["deliveryMs"] = time.Since(started).Milliseconds()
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

// waitForReadAheadPredecessor は再照会に未対応の要求だけに従来の保存待ちと制限時間を適用する。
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
	row, err := n.audioStore.Get(ctx, identity)
	if errors.Is(err, narration.ErrAssetMissing) || err == nil && row.State != "READY" {
		return &failure{409, "NOVEL_AUDIO_READ_AHEAD_UNAVAILABLE", false}
	}
	return err
}

// playbackAfterUpload は同じ利用者・原文版・保存試行の読み戻しだけを再利用する。
// 別の利用者の相乗りや既存の資産には通常のストア照合を適用する。
func (n *nativeNovel) playbackAfterUpload(
	ctx context.Context, ep episode, actor int64, revision string, item part, verified *verifiedPlayback,
) (nativeAsset, []byte, error) {
	if verified != nil && verified.joined && verified.asset.Identity == item.joinedKey(revision) &&
		actor > 0 && actor == verified.actor && verified.asset.SourceKey == ep.sourceKey() && verified.asset.Revision == revision {
		item.Identity = verified.asset.Identity
	}
	if verified == nil || actor <= 0 || actor != verified.actor ||
		verified.asset.SourceKey != ep.sourceKey() || verified.asset.Revision != revision ||
		verified.asset.Identity != item.Identity {
		return n.playbackAsset(ctx, item, revision)
	}

	// DB の現在行、原文版、退会状態は同じ読み取り時点で確認する。
	row, err := n.audioStore.GetForPlayback(ctx, item.Identity, ep.sourceKey(), revision, actor)
	switch {
	case errors.Is(err, narration.ErrActorDeleted):
		return row, nil, &failure{403, "ACCOUNT_UNAVAILABLE", false}
	case errors.Is(err, narration.ErrRevisionChanged):
		return row, nil, &failure{409, "SOURCE_REVISION_CHANGED", false}
	case errors.Is(err, narration.ErrAssetMissing) || err == nil && row.State != "READY":
		return row, nil, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
	case err != nil:
		return row, nil, err
	}

	// 試行やバイト列が一致しなければ現在の DB 行から読み直す。古い読み戻しで READY を解除しない。
	saved := verified.asset
	if row.Attempts == saved.Attempt && row.Key == verified.key && row.Bytes == saved.Bytes &&
		row.Checksum == saved.Checksum && len(verified.data) == row.Bytes && hash(string(verified.data)) == row.Checksum {
		return row, verified.data, nil
	}
	data, err := n.verifyAsset(ctx, item.Identity, row)
	return row, data, err
}

// playbackAsset は従来の共有キーを優先し、未準備の時だけ同じ原文版・出現位置の結合音声を調べる。
// 一時的な R2・DB 障害を未準備として扱わない。対象はヒントの有無に依存しない。
func (n *nativeNovel) playbackAsset(ctx context.Context, item part, revision string) (nativeAsset, []byte, error) {
	row, data, err := n.playableAsset(ctx, item)
	var missing *failure
	if item.Index == 0 && errors.As(err, &missing) && missing.code == "NOVEL_QWEN_AUDIO_NOT_PREPARED" {
		item.Identity = item.joinedKey(revision)
		return n.playableAsset(ctx, item)
	}
	return row, data, err
}

// playableAsset は READY の資産だけを読み、欠損と一時的なストレージ障害を区別する。
func (n *nativeNovel) playableAsset(ctx context.Context, item part) (nativeAsset, []byte, error) {
	row, err := n.audioStore.Get(ctx, item.Identity)
	if errors.Is(err, narration.ErrAssetMissing) || err == nil && row.State != "READY" {
		return row, nil, &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
	}
	if err != nil {
		return row, nil, err
	}

	data, err := n.verifyAsset(ctx, item.Identity, row)
	return row, data, err
}
