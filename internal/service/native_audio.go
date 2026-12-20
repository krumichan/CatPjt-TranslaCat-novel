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
	Revision     string  `json:"revision"`
	Segment      string  `json:"segmentId"`
	Language     string  `json:"language"`
	Index        int     `json:"partIndex"`
	Target       *string `json:"targetLanguage"`
	Voice        string  `json:"voice"`
	BufferMs     int     `json:"bufferMs,omitempty"`
	Attempt      *int    `json:"retryAttempt,omitempty"`
	AfterSegment string  `json:"afterSegmentId,omitempty"`
}

// playbackRequest は試行番号の明示を検知する。省略した旧クライアントは同じ初回キーのまま完了を待つ。
func (in nativePlayback) playbackRequest() preparationRequest {
	request := preparationRequest{Revision: in.Revision, Voice: in.Voice, BufferMs: in.BufferMs}
	if in.Attempt != nil {
		request.Attempt = *in.Attempt
		request.poll = true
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
	published, err := n.audioStore.Published(ctx, ep.sourceKey(), source.Revision, voice)
	return plan{Revision: source.Revision, Parts: items, Published: published}, err
}

// markReadyParts は既存資産の準備状態を計画に反映し、再生順を維持する。
func (n *nativeNovel) markReadyParts(ctx context.Context, items []part) error {
	identities := make([]string, len(items))
	for i := range items {
		identities[i] = items[i].Identity
	}

	// 保存済み状態を一度だけ取得し、計画上の各キーに結果を反映する。
	ready, err := n.audioStore.ReadyIdentities(ctx, identities)
	if err != nil {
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

	// 永続ストアへ書いた直後に読み戻す。実際に取得できる同じバイト列だけを READY の候補にする。
	if err = n.objects.Put(ctx, asset.Key, in.Data); err != nil {
		return nil, &failure{503, "NOVEL_AUDIO_STORE_UNAVAILABLE", true}
	}
	content, err := n.objects.Get(ctx, asset.Key)
	if err != nil || !bytes.Equal(content, in.Data) {
		return nil, &failure{503, "NOVEL_AUDIO_STORE_UNAVAILABLE", true}
	}

	// 保存中に原文が切り替わった場合や試行が交代した場合は、古いオブジェクトを READY にしない。
	err = n.audioStore.MarkReady(ctx, narration.PreparedAsset{
		Identity: item.Identity, SourceKey: ep.sourceKey(), Revision: in.Revision,
		Attempt: asset.Attempts, Checksum: hash(string(in.Data)), Bytes: len(in.Data), Duration: duration,
	})
	if errors.Is(err, narration.ErrRevisionChanged) {
		return nil, &failure{409, "SOURCE_REVISION_CHANGED", false}
	}
	if err != nil {
		return nil, err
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
		request := in.playbackRequest()
		request.actor = actor
		prepared, err = n.preparer.obtain(ctx, auth, ep, request, item)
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
	row, err := n.audioStore.Get(ctx, identity)
	if errors.Is(err, narration.ErrAssetMissing) || err == nil && row.State != "READY" {
		return &failure{409, "NOVEL_AUDIO_READ_AHEAD_UNAVAILABLE", false}
	}
	return err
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
