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
	"translacat/novel/internal/narration"
)

const (
	ttsJobsPath     = "/internal/v1/tts/jobs"
	ttsTextLimit    = 160
	ttsOpusLimit    = narration.OpusLimit
	ttsPCMLimit     = 24_000_000
	ttsLowBuffer    = 10_000
	ttsPollInterval = 200 * time.Millisecond
)

var ttsJobID = regexp.MustCompile(`^[a-f0-9]{32}$`)

type synthesisRequest struct {
	playback      bool
	identity      string
	text          string
	voice         string
	bufferMs      int
	attempt       int
	promote       <-chan int
	providerReady func()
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
	DeadlineMs    int64 `json:"deadline_ms"`
	FinishedMs    int64 `json:"finished_ms"`
	head          bool
	inline        []byte
	ID            string `json:"job_id"`
	State         string `json:"state"`
	Format        string `json:"format"`
	CacheHit      *bool  `json:"cache_hit"`
	ProviderReady bool   `json:"provider_ready,omitempty"`
}

// opusSynthesis はオーディオと、現在の要求中に新規合成が終わったかどうかを保持する。
type opusSynthesis struct {
	data  []byte
	fresh bool
}

// opus は Spring の保存単位を維持しながら、共有 TTS の文字数制限内で生成する。
func (t *ttsClient) opus(ctx context.Context, input synthesisRequest) (opusSynthesis, error) {
	// 分割・合成・再結合に同じ期限を使う。区間ごとに時限を作り直して全体の待機時間を伸ばさない。
	limit := preparationTimeout
	if input.playback {
		limit = playbackTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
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
		// 分割音声では最後の合成が終わるまで次の文の実行を許可しない。
		var release func()
		if i == len(texts)-1 {
			release = input.providerReady
		}
		result, bufferMs, err := t.chunk(ctx, key, req, input, i, release)
		if err != nil {
			return opusSynthesis{}, err
		}
		input.bufferMs = bufferMs
		chunks = append(chunks, result.data)
		fresh = fresh && result.fresh
	}
	// すべて成功した場合だけ確定音声を返す。一つならそのまま、複数なら発行用の単一ストリームに変換する。
	if len(chunks) == 0 {
		return opusSynthesis{}, &failure{422, "AUDIO_TEXT_INVALID", false}
	}
	if len(chunks) == 1 {
		return opusSynthesis{data: chunks[0], fresh: fresh}, nil
	}
	data, err := t.combine(ctx, chunks)
	return opusSynthesis{data: data, fresh: fresh && err == nil}, err
}

// ttsTexts は入力を Unicode コードポイントで数え、文字数の上限以内で句読点や改行を優先して分割する。空白だけの区間は TTS へ渡さない。
func ttsTexts(text string) []string {
	runes := []rune(text)
	var parts []string
	for len(runes) > 0 {
		// 分割位置は上限内に取り、後続がある場合は直前の自然な区切りを探す。
		end := min(len(runes), ttsTextLimit)
		if end < len(runes) {
			for i := end - 1; i >= end-32; i-- {
				if strings.ContainsRune("。！？!?、\n", runes[i]) {
					end = i + 1
					break
				}
			}
		}

		// 空白だけの要求は送らない。元の入力位置は空白区間を含めて前進させる。
		if section := string(runes[:end]); strings.TrimSpace(section) != "" {
			parts = append(parts, section)
		}
		runes = runes[end:]
	}
	return parts
}

// 明示再試行と同じ上限を用い、再接続や別タブからも同じ次の受付に合流させる。
const maxPlaybackAttempt = 31

// staleTerminal は旧実行の期限と終了時刻を両方確認する。現在の要求と同じ時限や不明な状態は進めない。
func (job ttsJob) staleTerminal(deadline int64) bool {
	now := time.Now().UnixMilli()
	if job.FinishedMs <= 0 || job.FinishedMs > now || job.DeadlineMs <= 0 ||
		job.DeadlineMs >= now || deadline <= now {
		return false
	}
	return job.State == "failed" || job.State == "cancelled" || job.State == "expired"
}

// chunk は一件の有効な受付 ID を追跡し、完成したオーディオだけを取得する。
func (t *ttsClient) chunk(
	ctx context.Context, key string, input ttsJobRequest, part synthesisRequest, index int, release func(),
) (opusSynthesis, int, error) {
	// 再入場時にだけ古い終端を辿る。昇格・通信エラー・実行中の照会ではキーを変えない。
	for attempt := part.attempt; ; attempt++ {
		job, err := t.submit(ctx, key, input)
		if err != nil {
			return opusSynthesis{}, input.BufferMs, err
		}
		if !part.playback || attempt >= maxPlaybackAttempt || !job.staleTerminal(input.DeadlineMs) {
			return t.awaitChunk(ctx, key, input, part.promote, release, job, time.Now().Add(ttsPollInterval))
		}
		key = fmt.Sprintf("%s:%d:%d", part.identity, attempt+1, index)
	}
}

// awaitChunk は検証済みの受付 ID を追跡し、取消と引き上げを当該区間に限定する。
func (t *ttsClient) awaitChunk(
	ctx context.Context, key string, input ttsJobRequest, promote <-chan int,
	release func(), job ttsJob, firstCheck time.Time,
) (opusSynthesis, int, error) {
	var err error
	// 受付時点で完了済みのジョブは、過去に成功した冪等キーも含むため新規合成に数えない。
	wasPending := job.State == "queued" || job.State == "running"

	// 受付 ID が確定してから状態・停止のパスを作る。応答を受け取れなかった段階で別の試行を取り消さない。
	path := ttsJobsPath + "/" + job.ID
	terminal := false
	defer func() {
		// ネットワーク障害で受付が曖昧な場合は削除せず、同じキーで要求を再開できる。
		if !terminal && ctx.Err() != nil {
			t.stop(ctx, path)
		}
	}()

	// 初回だけ受付後に経過した時間を差し引く。二回目以降の間隔と絶対期限は変えない。
	delay := time.Until(firstCheck)
	for {
		switch job.State {
		case "succeeded":
			terminal = true
			data := job.inline
			if data == nil {
				data, err = t.download(ctx, path+"/audio")
			}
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
		if ctx.Err() != nil {
			return opusSynthesis{}, input.BufferMs, ctx.Err()
		}
		timer := time.NewTimer(delay)
		delay = ttsPollInterval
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
			// 待機中に優先度の境界を越えたときだけ同じキーで更新する。別 ID が返った結果は現在の処理に取り込まない。
			updated, err := t.submit(ctx, key, input)
			if err != nil {
				return opusSynthesis{}, input.BufferMs, err
			}
			if updated.ID != job.ID {
				return opusSynthesis{}, input.BufferMs, &failure{502, "NOVEL_SHARED_TTS_RESPONSE_INVALID", false}
			}
			job = updated
		case <-timer.C:
			// GPU 完了の通知後は確定を待つ。古いサーバーの JSON も受け付ける。
			phase := ""
			if job.head {
				phase = "head"
				if release == nil {
					phase = "commit"
				}
			}
			job, err = t.status(ctx, path, job.ID, phase)
			job.head = phase != ""
			if err != nil {
				if ctx.Err() != nil {
					return opusSynthesis{}, input.BufferMs, ctx.Err()
				}
				return opusSynthesis{}, input.BufferMs, err
			}

			// 同じ ID の照会で供給元の完了が明示されたときだけ、エンコードと後続の合成を重ねる。
			if release != nil && job.State == "running" && job.ProviderReady && ctx.Err() == nil {
				release()
				release = nil
				if job.head {
					// 確定通知待ちへの移行時だけ通常の照会間隔を挟まない。
					delay = 0
				}
			}
		}
	}
}

// submit は JSON、絶対期限と冪等キーで共有 TTS の受付を呼び、200 または 202 の有効なジョブ情報だけを返す。
func (t *ttsClient) submit(ctx context.Context, key string, input ttsJobRequest) (ttsJob, error) {
	body, err := json.Marshal(input)
	if err != nil {
		return ttsJob{}, err
	}

	// JSON が生成できた場合にだけ、同じキーで共有 TTS へ受け付けを要求する。
	res, err := recoverAudioHTTP(ctx, true, func() (*http.Response, error) {
		return t.request(ctx, http.MethodPost, ttsJobsPath, key, body)
	})
	if err != nil {
		return ttsJob{}, err
	}
	return ttsJobResponse(res, "", http.StatusOK, http.StatusAccepted)
}

// status は一時的な照会障害だけを同じ受付 ID で再確認する。再送や締切の更新はしない。
func (t *ttsClient) status(ctx context.Context, path, id, phase string) (ttsJob, error) {
	for attempt := 0; ; attempt++ {
		job, err := t.statusOnce(ctx, path, id, phase)
		var problem *failure
		if attempt == 2 || !errors.As(err, &problem) || problem.code != "NOVEL_SHARED_TTS_UNAVAILABLE" {
			return job, err
		}
		select {
		case <-ctx.Done():
			return ttsJob{}, ctx.Err()
		case <-time.After((400 * time.Millisecond) << attempt):
		}
	}
}

// statusOnce は GET の 200 応答で照会 ID と Opus 形式を確認できる場合だけ状態を返す。
func (t *ttsClient) statusOnce(ctx context.Context, path, id, phase string) (ttsJob, error) {
	res, err := t.send(ctx, http.MethodGet, path, "", nil, phase)
	if err != nil {
		return ttsJob{}, err
	}

	// 応答を取得した後で ID を照合し、別ジョブの状態を受け入れない。
	if phase != "" && res.StatusCode == http.StatusOK && res.Header.Get("X-Novel-Job") != "" {
		defer res.Body.Close()
		hit := res.Header.Get("X-Novel-Cache")
		if res.Header.Get("X-Novel-Job") != id || !ttsJobID.MatchString(id) ||
			len(res.Header.Values("X-Novel-Job")) != 1 || len(res.Header.Values("X-Novel-Cache")) != 1 ||
			(hit != "hit" && hit != "miss") {
			return ttsJob{}, &failure{502, "NOVEL_SHARED_TTS_RESPONSE_INVALID", false}
		}

		// 通常のダウンロードと同じサイズ・形式検証を通してから保存に進む。
		data, err := opusResponse(res)
		if err != nil {
			return ttsJob{}, err
		}
		cached := hit == "hit"
		return ttsJob{ID: id, Format: "opus", State: "succeeded", CacheHit: &cached, inline: data}, nil
	}
	return ttsJobResponse(res, id, http.StatusOK)
}

// ttsJobResponse は許可された HTTP ステータスと、上限内のジョブ JSON の形式・ID を確認して返す。応答の本文はこの処理で閉じる。
func ttsJobResponse(res *http.Response, id string, accepted ...int) (ttsJob, error) {
	defer res.Body.Close()
	match := false
	for _, status := range accepted {
		match = match || status == res.StatusCode
	}
	if !match {
		return ttsJob{}, ttsFailure(res.StatusCode)
	}

	// HTTP の結果を先に分類し、許可された応答だけ本文サイズ・ジョブ ID・形式を確認する。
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

// download は共有 TTS の有限サイズの Opus を返す。保存側は使用するストレージの契約に従って再検証する。
func (t *ttsClient) download(ctx context.Context, path string) ([]byte, error) {
	res, err := recoverAudioHTTP(ctx, false, func() (*http.Response, error) {
		return t.request(ctx, http.MethodGet, path, "", nil)
	})
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, ttsFailure(res.StatusCode)
	}
	return opusResponse(res)
}

// opusResponse は受領経路を問わず同じ上限で Opus を検証する。本文は呼び出し元が閉じる。
func opusResponse(res *http.Response) ([]byte, error) {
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
	// 親の取消後でも停止を知らせられるよう短い別期限を持たせる。既知のジョブへの中断通知だけに使う。
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 3*time.Second)
	defer cancel()
	if res, err := t.request(ctx, http.MethodDelete, path, "", nil); err == nil {
		_ = res.Body.Close()
	}
}

// request は固定の共有 TTS 接続先にサービス用資格情報を送る。POST に JSON と冪等キーを付け、接続エラーと呼び出し側の取消を区別する。
func (t *ttsClient) request(ctx context.Context, method, path, key string, body []byte) (*http.Response, error) {
	return t.send(ctx, method, path, key, body, "")
}

// send は小説先頭の照会に限り応答形式を指定し、旧サーバーでも同じ URL に送る。
func (t *ttsClient) send(ctx context.Context, method, path, key string, body []byte, phase string) (*http.Response, error) {
	u := *t.origin
	u.Path = path
	r, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}

	// リクエストの接続先を決めた後、サービス資格情報と操作に必要なヘッダーだけを設定する。
	r.Header.Set("Authorization", "Bearer "+t.token)
	if phase != "" {
		r.Header.Set("X-Novel-Delivery", phase)
	}
	if method == http.MethodPost {
		r.Header.Set("Content-Type", "application/json")
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
	}

	// 呼び出し元の期限や取消はそのまま返し、接続先の障害は再試行可能な失敗に変換する。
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
	// 圧縮区間をそのまま連結せず、順番に同じ PCM 形式へ復号する。累積予算の残りを各変換へ渡す。
	var pcm bytes.Buffer
	for _, audio := range chunks {
		data, err := t.encode(ctx, audio, ttsPCMLimit-pcm.Len(),
			"-f", "ogg", "-i", "pipe:0", "-ac", "1", "-ar", "48000", "-f", "s16le", "pipe:1")
		if err != nil {
			return nil, err
		}
		_, _ = pcm.Write(data)
	}
	// 全 PCM がそろってから一つの Opus を生成する。空や既存契約で読めないヘッダーは成功として返さない。
	out, err := t.encode(ctx, pcm.Bytes(), ttsOpusLimit,
		"-f", "s16le", "-ar", "48000", "-ac", "1", "-i", "pipe:0",
		"-c:a", "libopus", "-b:a", "24k", "-vbr", "off", "-frame_duration", "20", "-f", "opus", "pipe:1")
	if err == nil && !isOggOpus(out) {
		return nil, &failure{502, "NOVEL_OPUS_ENCODING_FAILED", false}
	}
	return out, err
}

// encode は指定した ffmpeg 変換を標準入出力だけで実行し、上限内の出力を返す。空出力・実行失敗または呼び出し元の取消はエラーとして返す。
func (t *ttsClient) encode(ctx context.Context, input []byte, limit int, args ...string) ([]byte, error) {
	dst := &limitedOutput{remaining: limit}
	cmd := exec.CommandContext(ctx, t.ffmpeg,
		append([]string{"-hide_banner", "-loglevel", "error", "-nostdin"}, args...)...)
	cmd.Stdin = bytes.NewReader(input)
	cmd.Stdout = dst

	// 変換を開始する前に出力先へ上限を設定済み。終了後は取消と変換失敗を分ける。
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

// Write は残りの出力予算内に収まる場合だけバッファに書き込み、実際に書いた量を残りから差し引く。超過する書き込みは全体を拒否する。
func (o *limitedOutput) Write(p []byte) (int, error) {
	if len(p) > o.remaining {
		return 0, errors.New("audio output exceeds limit")
	}

	// 上限内で受理したバイト数だけ、次に書ける残量から引く。
	n, err := o.buffer.Write(p)
	o.remaining -= n
	return n, err
}
