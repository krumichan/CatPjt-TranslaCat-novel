package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"os/exec"
	"regexp"
	"strings"
	"time"
)

const (
	ttsJobsPath  = "/internal/v1/tts/jobs"
	ttsTextLimit = 160
	ttsOpusLimit = 5_000_000
	ttsPCMLimit  = 24_000_000
	ttsLowBuffer = 10_000
)

var ttsJobID = regexp.MustCompile(`^[a-f0-9]{32}$`)

type synthesisRequest struct {
	identity string
	text     string
	voice    string
	bufferMs int
	attempt  int
	promote  <-chan int
}

type ttsClient struct {
	origin *url.URL
	client *http.Client
	token  string
	ffmpeg string
}

type ttsJobRequest struct {
	Text       string  `json:"text"`
	Language   string  `json:"language"`
	Voice      string  `json:"voice"`
	Speed      float64 `json:"speed"`
	Mode       string  `json:"mode"`
	BufferMs   int     `json:"buffer_ms"`
	DeadlineMs int64   `json:"deadline_ms"`
}

type ttsJob struct {
	ID       string `json:"job_id"`
	State    string `json:"state"`
	Format   string `json:"format"`
	CacheHit *bool  `json:"cache_hit"`
}

// opusSynthesis はオーディオと、現在の要求中に新規合成が終わったかどうかを保持する。
type opusSynthesis struct {
	data  []byte
	fresh bool
}

// opus は Spring の保存単位を維持しながら、共有 TTS の文字数制限内で生成する。
func (t *ttsClient) opus(ctx context.Context, input synthesisRequest) (opusSynthesis, error) {
	ctx, cancel := context.WithTimeout(ctx, preparationTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	texts := ttsTexts(input.text)
	chunks := make([][]byte, 0, len(texts))
	fresh := true
	for i, text := range texts {
		// 分割後のキーは保存 identity と意図的な再試行番号から決め、再生速度を固定する。
		key := fmt.Sprintf("%s:%d:%d", input.identity, input.attempt, i)
		req := ttsJobRequest{
			Text: text, Language: "ja", Voice: input.voice, Speed: 1,
			Mode: "playback", BufferMs: input.bufferMs, DeadlineMs: deadline.UnixMilli(),
		}
		// 先行区間で発生した昇格を途中から始まる区間にも引き継ぐ。
		select {
		case urgent := <-input.promote:
			input.bufferMs = min(input.bufferMs, urgent)
			req.BufferMs = input.bufferMs
		default:
		}
		result, bufferMs, err := t.chunk(ctx, key, req, input.promote)
		if err != nil {
			return opusSynthesis{}, err
		}
		input.bufferMs = bufferMs
		chunks = append(chunks, result.data)
		fresh = fresh && result.fresh
	}
	if len(chunks) == 0 {
		return opusSynthesis{}, &failure{422, "AUDIO_TEXT_INVALID", false}
	}
	if len(chunks) == 1 {
		return opusSynthesis{data: chunks[0], fresh: fresh}, nil
	}
	data, err := t.combine(ctx, chunks)
	return opusSynthesis{data: data, fresh: fresh && err == nil}, err
}

// ttsTexts は Unicode コードポイントを維持し、上限付近にある句点を優先して分割する。
func ttsTexts(text string) []string {
	runes := []rune(text)
	var parts []string
	for len(runes) > 0 {
		end := min(len(runes), ttsTextLimit)
		if end < len(runes) {
			for i := end - 1; i >= end-32; i-- {
				if strings.ContainsRune("。！？!?、\n", runes[i]) {
					end = i + 1
					break
				}
			}
		}
		if section := string(runes[:end]); strings.TrimSpace(section) != "" {
			parts = append(parts, section)
		}
		runes = runes[end:]
	}
	return parts
}

// chunk は TTS へ一度接収し、同じジョブ ID の状態を追って完成したオーディオだけを取得する。
func (t *ttsClient) chunk(ctx context.Context, key string, input ttsJobRequest, promote <-chan int) (opusSynthesis, int, error) {
	job, err := t.submit(ctx, key, input)
	if err != nil {
		return opusSynthesis{}, input.BufferMs, err
	}

	// 受付時点で完了済みのジョブは、過去に成功した冪等キーも含むため新規合成に数えない。
	wasPending := job.State == "queued" || job.State == "running"
	path := ttsJobsPath + "/" + job.ID
	terminal := false
	defer func() {
		// ネットワーク障害で受付が曖昧な場合は削除せず、同じキーで要求を再開できる。
		if !terminal && ctx.Err() != nil {
			t.stop(ctx, path)
		}
	}()

	for {
		switch job.State {
		case "succeeded":
			terminal = true
			data, err := t.download(ctx, path+"/audio")
			fresh := wasPending && job.CacheHit != nil && !*job.CacheHit && err == nil
			return opusSynthesis{data: data, fresh: fresh}, input.BufferMs, err
		case "expired":
			terminal = true
			return opusSynthesis{}, input.BufferMs, &failure{504, "NOVEL_SHARED_TTS_DEADLINE", true}
		case "failed", "cancelled":
			terminal = true
			return opusSynthesis{}, input.BufferMs, &failure{503, "NOVEL_SHARED_TTS_JOB_TERMINAL", true}
		case "queued", "running":
		default:
			return opusSynthesis{}, input.BufferMs, &failure{502, "NOVEL_SHARED_TTS_RESPONSE_INVALID", false}
		}

		// 低い再生バッファを検知した場合に限り、同じキーで順番を昇格させる。
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return opusSynthesis{}, input.BufferMs, ctx.Err()
		case buffer := <-promote:
			timer.Stop()
			if buffer >= input.BufferMs {
				continue
			}
			previous := input.BufferMs
			input.BufferMs = buffer
			if job.State != "queued" || previous < ttsLowBuffer || buffer >= ttsLowBuffer {
				continue
			}
			updated, err := t.submit(ctx, key, input)
			if err != nil {
				return opusSynthesis{}, input.BufferMs, err
			}
			if updated.ID != job.ID {
				return opusSynthesis{}, input.BufferMs, &failure{502, "NOVEL_SHARED_TTS_RESPONSE_INVALID", false}
			}
			job = updated
		case <-timer.C:
			job, err = t.status(ctx, path, job.ID)
			if err != nil {
				if ctx.Err() != nil {
					return opusSynthesis{}, input.BufferMs, ctx.Err()
				}
				return opusSynthesis{}, input.BufferMs, err
			}
		}
	}
}

// submit は現在の再生バッファと絶対期限を定義された受付契約で申し込む。
func (t *ttsClient) submit(ctx context.Context, key string, input ttsJobRequest) (ttsJob, error) {
	body, err := json.Marshal(input)
	if err != nil {
		return ttsJob{}, err
	}
	res, err := t.request(ctx, http.MethodPost, ttsJobsPath, key, body)
	if err != nil {
		return ttsJob{}, err
	}
	return ttsJobResponse(res, "", http.StatusOK, http.StatusAccepted)
}

// status は既知の ID と音声形式が一致する状態応答だけを処理する。
func (t *ttsClient) status(ctx context.Context, path, id string) (ttsJob, error) {
	res, err := t.request(ctx, http.MethodGet, path, "", nil)
	if err != nil {
		return ttsJob{}, err
	}
	return ttsJobResponse(res, id, http.StatusOK)
}

// ttsJobResponse は内部失敗の詳細やリクエスト本文を外部に公開しない。
func ttsJobResponse(res *http.Response, id string, accepted ...int) (ttsJob, error) {
	defer res.Body.Close()
	match := false
	for _, status := range accepted {
		match = match || status == res.StatusCode
	}
	if !match {
		return ttsJob{}, ttsFailure(res.StatusCode)
	}
	var job ttsJob
	data, err := readBounded(res.Body, 64<<10)
	if err != nil || json.Unmarshal(data, &job) != nil || !ttsJobID.MatchString(job.ID) ||
		(id != "" && id != job.ID) || job.Format != "opus" {
		return ttsJob{}, &failure{502, "NOVEL_SHARED_TTS_RESPONSE_INVALID", false}
	}
	return job, nil
}

// ttsFailure は上流からの拒否と、再試行できる一時的な障害を分ける。
func ttsFailure(status int) error {
	if status == http.StatusTooManyRequests || status >= 500 {
		return &failure{503, "NOVEL_SHARED_TTS_UNAVAILABLE", true}
	}
	return &failure{502, "NOVEL_SHARED_TTS_REJECTED", false}
}

// download は共有 TTS の Opus だけを受け入れ、保存直前の厳密検査は Spring が行う。
func (t *ttsClient) download(ctx context.Context, path string) ([]byte, error) {
	res, err := t.request(ctx, http.MethodGet, path, "", nil)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, ttsFailure(res.StatusCode)
	}
	media, params, headerErr := mime.ParseMediaType(res.Header.Get("Content-Type"))
	data, err := readBounded(res.Body, ttsOpusLimit)
	if headerErr != nil || media != "audio/ogg" || params["codecs"] != "opus" ||
		err != nil || !isOggOpus(data) {
		return nil, &failure{502, "NOVEL_SHARED_TTS_RESPONSE_INVALID", false}
	}
	return data, nil
}

// stop は共有需要が消えて期限・キャンセルが確定した場合に、既知のジョブだけを取り消す。
func (t *ttsClient) stop(parent context.Context, path string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 3*time.Second)
	defer cancel()
	if res, err := t.request(ctx, http.MethodDelete, path, "", nil); err == nil {
		_ = res.Body.Close()
	}
}

// request はユーザーのセッションを転送せず、共有 TTS 専用資格情報だけを固定先に送る。
func (t *ttsClient) request(ctx context.Context, method, path, key string, body []byte) (*http.Response, error) {
	u := *t.origin
	u.Path = path
	r, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	r.Header.Set("Authorization", "Bearer "+t.token)
	if method == http.MethodPost {
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", key)
	}
	res, err := t.client.Do(r)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, &failure{503, "NOVEL_SHARED_TTS_UNAVAILABLE", true}
	}
	return res, nil
}

// isOggOpus は空データや別形式を排除する最低限のコンテナ照合を行う。
func isOggOpus(data []byte) bool {
	return len(data) >= 47 && bytes.HasPrefix(data, []byte("OggS")) && bytes.Contains(data[:47], []byte("OpusHead"))
}

// combine は複数音声区間を PCM で連結し、Spring の単一 Ogg ストリームに収める。
func (t *ttsClient) combine(ctx context.Context, chunks [][]byte) ([]byte, error) {
	var pcm bytes.Buffer
	for _, audio := range chunks {
		data, err := t.encode(ctx, audio, ttsPCMLimit-pcm.Len(),
			"-f", "ogg", "-i", "pipe:0", "-ac", "1", "-ar", "48000", "-f", "s16le", "pipe:1")
		if err != nil {
			return nil, err
		}
		_, _ = pcm.Write(data)
	}
	out, err := t.encode(ctx, pcm.Bytes(), ttsOpusLimit,
		"-f", "s16le", "-ar", "48000", "-ac", "1", "-i", "pipe:0",
		"-c:a", "libopus", "-b:a", "24k", "-vbr", "off", "-frame_duration", "20", "-f", "opus", "pipe:1")
	if err == nil && !isOggOpus(out) {
		return nil, &failure{502, "NOVEL_OPUS_ENCODING_FAILED", false}
	}
	return out, err
}

// encode は標準入出力だけで変換し、PCM と圧縮音声のサイズが上限を超えたら処理を止める。
func (t *ttsClient) encode(ctx context.Context, input []byte, limit int, args ...string) ([]byte, error) {
	dst := &limitedOutput{remaining: limit}
	cmd := exec.CommandContext(ctx, t.ffmpeg, append([]string{"-hide_banner", "-loglevel", "error", "-nostdin"}, args...)...)
	cmd.Stdin = bytes.NewReader(input)
	cmd.Stdout = dst
	if err := cmd.Run(); err != nil || dst.buffer.Len() == 0 {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, &failure{502, "NOVEL_OPUS_ENCODING_FAILED", false}
	}
	return dst.buffer.Bytes(), nil
}

type limitedOutput struct {
	buffer    bytes.Buffer
	remaining int
}

// Write は ReaderFrom の暗黙的な利用を許さず、変換先のメモリー量を制限する。
func (o *limitedOutput) Write(p []byte) (int, error) {
	if len(p) > o.remaining {
		return 0, errors.New("audio output exceeds limit")
	}
	n, err := o.buffer.Write(p)
	o.remaining -= n
	return n, err
}
