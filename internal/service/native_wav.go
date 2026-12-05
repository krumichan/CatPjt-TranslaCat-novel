package service

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

type novelWAVProfile struct {
	Voice    string `json:"voice"`
	Provider string `json:"provider"`
	Model    string `json:"model"`
	Version  string `json:"version"`
	policy   string
}

// wavProfile は Spring の voice・model・policy の組を使い、魚音声の版を依存先から取得する。
func (n *nativeNovel) wavProfile(ctx context.Context, voice, language string) (novelWAVProfile, error) {
	if nativeVoice(voice) {
		return novelWAVProfile{Voice: voice, Provider: "qwen", Model: preparedModel, policy: voice + "-v1"}, nil
	}
	fish := voice == "fish-audio-01" || voice == "fish-audio-02"
	if voice != "marin" && voice != "cedar" && !fish {
		return novelWAVProfile{}, &failure{400, "NOVEL_AUDIO_VOICE_INVALID", false}
	}
	if fish && language != "ja" {
		return novelWAVProfile{}, &failure{400, "NOVEL_AUDIO_VOICE_LANGUAGE_INVALID", false}
	}
	if n.wav == nil {
		return novelWAVProfile{}, &failure{503, "NOVEL_DEPENDENCY_UNAVAILABLE", true}
	}
	var profile novelWAVProfile
	if err := n.wav.call(ctx, http.MethodGet, "/v1/novel-wav/profiles/"+voice, nil, nil, &profile); err != nil {
		return profile, err
	}
	if profile.Voice != voice || !nativeModelName.MatchString(profile.Model) ||
		(fish && (profile.Provider != "fish" || profile.Model != "drama-3" || !routeID.MatchString(profile.Version))) ||
		(!fish && profile.Provider != "openai") {
		return novelWAVProfile{}, &failure{502, "AUDIO_RESPONSE_INVALID", false}
	}
	profile.policy = "pronunciation-plain-v1-" + voice + "-normal"
	if fish {
		profile.policy = voice + "-" + profile.Version
	}
	return profile, nil
}

// privateWAVID は回、actor、言語、分割、文の SHA と旧音声ポリシーで Cache identity を固定する。
func privateWAVID(ep episode, actor int64, language string, index int, textHash string, profile novelWAVProfile) string {
	return hash(strings.Join([]string{ep.sourceKey(), strconv.FormatInt(actor, 10), language,
		strconv.Itoa(index), textHash, profile.policy, profile.Model, "wav"}, "|"))
}

// privateAsset は actor の音声を別テーブルに置き、共有発行の検証対象に入れない。
func (n *nativeNovel) privateAsset(ctx context.Context, actor int64, id string) (nativeAsset, error) {
	return nativeAssetFrom(n.db.QueryRowContext(ctx, "SELECT "+nativeAssetColumns+
		" FROM novel_go_private_asset WHERE identity_hash=? AND actor_id=?", id, actor))
}

// reservePrivateAsset は provider 呼び出しと PUT の前に排他的試行と耐久消去台帳を確定する。
func (n *nativeNovel) reservePrivateAsset(ctx context.Context, actor int64, id string) (nativeAsset, error) {
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return nativeAsset{}, err
	}
	defer tx.Rollback()
	if err = requireNovelActor(ctx, tx, actor); err != nil {
		return nativeAsset{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT IGNORE INTO novel_go_private_asset(identity_hash,actor_id,state,attempts,
		lease_until,object_key,checksum_sha256,byte_size,duration_seconds) VALUES(?,?,'MISSING',0,0,'','',0,0)`, id, actor)
	if err != nil {
		return nativeAsset{}, err
	}
	asset, err := nativeAssetFrom(tx.QueryRowContext(ctx, "SELECT "+nativeAssetColumns+
		" FROM novel_go_private_asset WHERE identity_hash=? AND actor_id=? FOR UPDATE", id, actor))
	if err != nil {
		return nativeAsset{}, err
	}
	if asset.State == "READY" {
		return asset, tx.Commit()
	}
	if asset.State == "UPLOADING" && asset.Lease > time.Now().UnixMilli() {
		return nativeAsset{}, &failure{503, "NOVEL_AUDIO_PREPARATION_BUSY", true}
	}
	asset.Attempts++
	asset.Key = "novel/audio/v1/" + id + "/" + strconv.Itoa(asset.Attempts) + ".wav"
	asset.Lease = time.Now().Add(nativeAudioLease).UnixMilli()
	asset.State = "UPLOADING"
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_private_asset SET state=?,attempts=?,lease_until=?,object_key=?
		WHERE identity_hash=?`, asset.State, asset.Attempts, asset.Lease, asset.Key, id)
	if err != nil {
		return nativeAsset{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_private_write(object_key,actor_id,delete_after) VALUES(?,?,?)`,
		asset.Key, actor, asset.Lease)
	if err != nil {
		return nativeAsset{}, err
	}
	return asset, tx.Commit()
}

// storePrivateWAV は削除受付と PUT を直列化し、読み戻し一致後のみ音声を READY にする。
func (n *nativeNovel) storePrivateWAV(ctx context.Context, actor int64, id string, asset nativeAsset, data []byte, duration float64) error {
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = requireNovelActor(ctx, tx, actor); err != nil {
		return err
	}
	var owned string
	err = tx.QueryRowContext(ctx, `SELECT object_key FROM novel_go_private_asset WHERE identity_hash=? AND actor_id=?
		AND state='UPLOADING' AND attempts=? AND lease_until>? FOR UPDATE`, id, actor, asset.Attempts,
		time.Now().Add(16*time.Second).UnixMilli()).Scan(&owned)
	if errors.Is(err, sql.ErrNoRows) {
		return &failure{503, "NOVEL_AUDIO_PREPARATION_BUSY", true}
	}
	if err != nil {
		return err
	}
	writeCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err = n.objects.Put(writeCtx, owned, data); err != nil {
		return &failure{503, "AUDIO_OBJECT_STORE_UNAVAILABLE", true}
	}
	received, err := n.objects.Get(writeCtx, owned)
	checksum := hash(string(data))
	if err != nil || len(received) != len(data) || hash(string(received)) != checksum {
		return &failure{502, "AUDIO_OBJECT_INVALID", true}
	}
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_private_asset SET state='READY',lease_until=0,checksum_sha256=?,
		byte_size=?,duration_seconds=? WHERE identity_hash=?`, checksum, len(data), duration, id)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_private_write SET delete_after=0 WHERE object_key=?`, owned)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// obtainPrivateWAV は READY を先に検証し、欠損した場合だけ一つの試行を取得する。
func (n *nativeNovel) obtainPrivateWAV(ctx context.Context, actor int64, id string, create func() ([]byte, float64, error)) ([]byte, float64, string, error) {
	for pass := 0; pass < 2; pass++ {
		asset, err := n.privateAsset(ctx, actor, id)
		if err == nil && asset.State == "READY" {
			data, readErr := n.objects.Get(ctx, asset.Key)
			if readErr == nil && len(data) == asset.Bytes && hash(string(data)) == asset.Checksum {
				return data, asset.Duration, "HIT", nil
			}
			if !errors.Is(readErr, os.ErrNotExist) {
				return nil, 0, "", &failure{502, "AUDIO_OBJECT_INVALID", true}
			}
			_, err = n.db.ExecContext(ctx, `UPDATE novel_go_private_asset SET state='MISSING'
				WHERE identity_hash=? AND actor_id=? AND state='READY' AND attempts=?`, id, actor, asset.Attempts)
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, 0, "", err
		}
		if create == nil {
			return nil, 0, "", &failure{409, "NOVEL_QWEN_AUDIO_NOT_PREPARED", false}
		}
		asset, err = n.reservePrivateAsset(ctx, actor, id)
		if err != nil {
			var problem *failure
			if errors.As(err, &problem) && problem.code == "NOVEL_AUDIO_PREPARATION_BUSY" {
				return n.waitPrivateWAV(ctx, actor, id)
			}
			return nil, 0, "", err
		}
		if asset.State == "READY" {
			continue
		}
		data, duration, err := create()
		if err != nil {
			// provider 失敗時はまだ PUT していない。本試行の終了だけを記録する。
			_, _ = n.db.ExecContext(ctx, `UPDATE novel_go_private_asset SET state='MISSING' WHERE identity_hash=? AND attempts=?`, id, asset.Attempts)
			_, _ = n.db.ExecContext(ctx, `UPDATE novel_go_private_write SET delete_after=0 WHERE object_key=?`, asset.Key)
			return nil, 0, "", err
		}
		if err = n.storePrivateWAV(ctx, actor, id, asset, data, duration); err != nil {
			return nil, 0, "", err
		}
		return data, duration, "MISS", nil
	}
	return nil, 0, "", &failure{503, "NOVEL_AUDIO_PREPARATION_BUSY", true}
}

// waitPrivateWAV は別 worker の合成を再実行せず、Spring と同じ発行待ちの上限を適用する。
func (n *nativeNovel) waitPrivateWAV(ctx context.Context, actor int64, id string) ([]byte, float64, string, error) {
	select {
	case n.wavWait <- struct{}{}:
		defer func() { <-n.wavWait }()
	default:
		return nil, 0, "", &failure{429, "AUDIO_QUEUE_FULL", true}
	}
	deadline, cancel := context.WithTimeout(ctx, 31*time.Second)
	defer cancel()
	ticker := time.NewTicker(120 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-deadline.Done():
			return nil, 0, "", &failure{503, "AUDIO_INTERRUPTED", true}
		case <-ticker.C:
			row, err := n.privateAsset(deadline, actor, id)
			if err != nil || row.State == "MISSING" {
				return nil, 0, "", &failure{502, "AUDIO_GENERATION_FAILED", true}
			}
			if row.State != "READY" {
				continue
			}
			data, err := n.objects.Get(deadline, row.Key)
			if err != nil || len(data) != row.Bytes || hash(string(data)) != row.Checksum {
				return nil, 0, "", &failure{502, "AUDIO_OBJECT_INVALID", true}
			}
			return data, row.Duration, "COALESCED", nil
		}
	}
}

// privateWAVText は現在版の原文または actor が現在選択している辞書版の翻訳を解決する。
func (n *nativeNovel) privateWAVText(ctx context.Context, ep episode, actor int64, in nativePlayback, target string) ([]string, any, error) {
	source, err := n.sourceFor(ctx, ep)
	if err != nil {
		return nil, nil, err
	}
	if source.Revision != in.Revision {
		return nil, nil, &failure{409, "SOURCE_REVISION_CHANGED", false}
	}
	for _, seg := range source.Segments {
		if seg.ID != in.Segment {
			continue
		}
		if in.Language == "ja" {
			return novelSpeechParts(seg.Plain)
		}
		if (in.Language != "ko" && in.Language != "en") || in.Language != target {
			return nil, nil, &failure{400, "AUDIO_LANGUAGE_INVALID", false}
		}
		glossary, err := n.readGlossary(ctx, ep, actor, target)
		if err != nil {
			return nil, nil, err
		}
		job, err := n.latestJob(ctx, ep, source, target, glossary, actor)
		if err != nil {
			return nil, nil, err
		}
		if job == nil || job.Results[seg.ID] == "" {
			return nil, nil, &failure{409, "TRANSLATION_NOT_READY", false}
		}
		parts, _, err := novelSpeechParts(job.Results[seg.ID])
		return parts, job.Key, err
	}
	return nil, nil, &failure{404, "SEGMENT_NOT_FOUND", false}
}

// novelSpeechParts は Java の空文と 12000 UTF-16 上限を音声分割に適用する。
func novelSpeechParts(text string) ([]string, any, error) {
	if storyLength(text) == 0 || catalogUTF16(text) > 12000 {
		return nil, nil, &failure{422, "AUDIO_TEXT_INVALID", false}
	}
	return speechChunks(text), nil, nil
}

// linkPrivateWAV は削除後の公開を防ぎ、元の回・区間・翻訳 cache key を資産に結び付ける。
func (n *nativeNovel) linkPrivateWAV(ctx context.Context, ep episode, actor int64, in nativePlayback, id string, translation any) error {
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = requireNovelActor(ctx, tx, actor); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_private_link(source_key,revision,actor_id,segment_id,language,
		part_index,identity_hash,translation_key) VALUES(?,?,?,?,?,?,?,?)
		ON DUPLICATE KEY UPDATE identity_hash=?,translation_key=?`, ep.sourceKey(), in.Revision,
		actor, in.Segment, in.Language, in.Index, id, translation, id, translation)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// renderPrivateWAV は旧ボイスでのみ合成依存を呼び、準備済み Qwen は個人キャッシュを読む。
func (n *nativeNovel) renderPrivateWAV(ctx context.Context, ep episode, actor int64, in nativePlayback, target string) (map[string]any, error) {
	parts, translation, err := n.privateWAVText(ctx, ep, actor, in, target)
	if err != nil {
		return nil, err
	}
	if in.Index < 0 || in.Index >= len(parts) {
		return nil, &failure{400, "AUDIO_PART_INVALID", false}
	}
	profile, err := n.wavProfile(ctx, in.Voice, in.Language)
	if err != nil {
		return nil, err
	}
	text := parts[in.Index]
	id := privateWAVID(ep, actor, in.Language, in.Index, hash(text), profile)
	var create func() ([]byte, float64, error)
	trace := jobID()
	start := time.Now()
	if !nativeVoice(in.Voice) {
		create = func() ([]byte, float64, error) {
			select {
			case n.wavSlots <- struct{}{}:
				defer func() { <-n.wavSlots }()
			default:
				return nil, 0, &failure{429, "AUDIO_QUEUE_FULL", true}
			}
			var output struct {
				Data []byte `json:"audioBase64"`
				Type string `json:"contentType"`
			}
			input := map[string]any{"profile": profile, "language": in.Language, "text": text, "traceId": trace, "idempotencyKey": id}
			if err := n.wav.call(ctx, http.MethodPost, "/v1/novel-wav/speech", nil, input, &output); err != nil {
				return nil, 0, err
			}
			duration, ok := novelWAVDuration(output.Data, false)
			if output.Type != "audio/wav" || !ok {
				return nil, 0, &failure{502, "AUDIO_RESPONSE_INVALID", false}
			}
			return output.Data, duration, nil
		}
	}
	data, duration, disposition, err := n.obtainPrivateWAV(ctx, actor, id, create)
	if err != nil {
		return nil, err
	}
	if err = n.linkPrivateWAV(ctx, ep, actor, in, id, translation); err != nil {
		return nil, err
	}
	return map[string]any{"revision": in.Revision, "segmentId": in.Segment, "language": in.Language,
		"partIndex": in.Index, "partCount": len(parts), "audioBase64": data, "contentType": "audio/wav",
		"durationSeconds": duration, "provider": profile.Provider, "model": profile.Model,
		"audioPolicyVersion": profile.policy + "|" + profile.Model, "traceId": trace,
		"cacheDisposition": disposition, "timings": map[string]any{"requestMs": time.Since(start).Milliseconds()}}, nil
}

// privateWAVPlan は未指定または WAV 指定時に従来の actor 用アップロード計画を返す。
func (n *nativeNovel) privateWAVPlan(ctx context.Context, ep episode, actor int64, voice string) (plan, error) {
	if !nativeVoice(voice) {
		return plan{}, &failure{400, "NOVEL_AUDIO_VOICE_INVALID", false}
	}
	source, err := n.sourceFor(ctx, ep)
	if err != nil {
		return plan{}, err
	}
	profile, _ := n.wavProfile(ctx, voice, "ja")
	items := nativeParts(ep, source, voice)
	for i := range items {
		item := &items[i]
		item.Identity = privateWAVID(ep, actor, "ja", item.Index, item.TextHash, profile)
		row, err := n.privateAsset(ctx, actor, item.Identity)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return plan{}, err
		}
		item.Ready = err == nil && row.State == "READY"
	}
	return plan{Revision: source.Revision, Parts: items}, nil
}

// uploadPrivateWAV は現在の区間に一致する Qwen PCM だけを個人キーへ保存する。
func (n *nativeNovel) uploadPrivateWAV(ctx context.Context, ep episode, actor int64, in nativeUpload) (map[string]string, error) {
	if !nativeVoice(in.Voice) {
		return nil, &failure{400, "NOVEL_AUDIO_VOICE_INVALID", false}
	}
	play := nativePlayback{Revision: in.Revision, Segment: in.Segment, Index: in.Index, Language: "ja", Voice: in.Voice}
	parts, _, err := n.privateWAVText(ctx, ep, actor, play, "ja")
	if err != nil {
		return nil, err
	}
	if in.Index < 0 || in.Index >= len(parts) {
		return nil, &failure{400, "AUDIO_PART_INVALID", false}
	}
	if hash(parts[in.Index]) != in.TextSHA {
		return nil, &failure{409, "AUDIO_PREPARATION_TEXT_CHANGED", false}
	}
	profile, _ := n.wavProfile(ctx, in.Voice, "ja")
	id := privateWAVID(ep, actor, "ja", in.Index, in.TextSHA, profile)
	_, _, disposition, err := n.obtainPrivateWAV(ctx, actor, id, func() ([]byte, float64, error) {
		duration, ok := novelWAVDuration(in.Data, true)
		if !ok {
			return nil, 0, &failure{422, "AUDIO_PREPARATION_WAV_INVALID", false}
		}
		return in.Data, duration, nil
	})
	if err != nil {
		return nil, err
	}
	if err = n.linkPrivateWAV(ctx, ep, actor, play, id, nil); err != nil {
		return nil, err
	}
	return map[string]string{"identity": id, "cacheDisposition": disposition}, nil
}

// novelWAVDuration は RIFF chunk と PCM frame を検証し、準備音声には 24kHz mono PCM16 を要求する。
func novelWAVDuration(data []byte, prepared bool) (float64, bool) {
	if len(data) < 44 || len(data) > ttsOpusLimit || string(data[:4]) != "RIFF" || string(data[8:12]) != "WAVE" ||
		uint64(binary.LittleEndian.Uint32(data[4:8]))+8 != uint64(len(data)) {
		return 0, false
	}
	var rate, byteRate, block, audioBytes uint32
	for offset := 12; offset+8 <= len(data); {
		length := int(binary.LittleEndian.Uint32(data[offset+4 : offset+8]))
		if length > len(data)-offset-8 || length+length%2 > len(data)-offset-8 {
			return 0, false
		}
		body := data[offset+8 : offset+8+length]
		switch string(data[offset : offset+4]) {
		case "fmt ":
			if length < 16 || rate != 0 || binary.LittleEndian.Uint16(body[:2]) != 1 {
				return 0, false
			}
			rate, byteRate = binary.LittleEndian.Uint32(body[4:8]), binary.LittleEndian.Uint32(body[8:12])
			block = uint32(binary.LittleEndian.Uint16(body[12:14]))
			channels, bits := binary.LittleEndian.Uint16(body[2:4]), binary.LittleEndian.Uint16(body[14:16])
			if channels == 0 || bits == 0 || bits%8 != 0 || block != uint32(channels)*uint32(bits/8) ||
				(prepared && (rate != 24000 || channels != 1 || bits != 16)) {
				return 0, false
			}
		case "data":
			if audioBytes != 0 {
				return 0, false
			}
			audioBytes = uint32(length)
		}
		offset += 8 + length + length%2
	}
	if rate == 0 || block == 0 || uint64(rate)*uint64(block) != uint64(byteRate) || audioBytes == 0 || audioBytes%block != 0 {
		return 0, false
	}
	return float64(audioBytes) / float64(byteRate), true
}
