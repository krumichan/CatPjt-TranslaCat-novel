package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

const fixtureTTSID = "a1234567890abcdef1234567890abcde"
const fixtureTTSToken = "synthetic-novel-service-token"

type submittedTTS struct {
	key     string
	request ttsJobRequest
}

// TestAsyncTTSWireContract は予約と昇格が同じキーを使い、完成音声だけを受信することを確認する。
func TestAsyncTTSWireContract(t *testing.T) {
	offered := make(chan submittedTTS, 2)
	cacheHit := false
	profile := ttsJob{ID: fixtureTTSID, Format: "opus", State: "queued"}
	audio := append([]byte("OggS"), bytes.Repeat([]byte("x"), 24)...)
	audio = append(audio, []byte("OpusHead")...)
	audio = append(audio, bytes.Repeat([]byte("x"), 11)...)
	var postCount atomic.Int32

	// テストサーバーには Novel 向け Bearer だけが届く。
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+fixtureTTSToken || r.Header.Get("Cookie") != "" {
			http.Error(w, "wire auth", 401)
			return
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == ttsJobsPath:
			var command ttsJobRequest
			if err := json.NewDecoder(r.Body).Decode(&command); err != nil {
				http.Error(w, "wire request", 400)
				return
			}
			postCount.Add(1)
			offered <- submittedTTS{r.Header.Get("Idempotency-Key"), command}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(profile)
		case r.Method == http.MethodGet && r.URL.Path == ttsJobsPath+"/"+fixtureTTSID:
			state := profile
			if postCount.Load() == 2 {
				state.State = "succeeded"
				state.CacheHit = &cacheHit
			}
			_ = json.NewEncoder(w).Encode(state)
		case r.Method == http.MethodGet && r.URL.Path == ttsJobsPath+"/"+fixtureTTSID+"/audio":
			w.Header().Set("Content-Type", "audio/ogg; codecs=opus")
			_, _ = w.Write(audio)
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()
	origin, err := url.Parse(stub.URL)
	if err != nil {
		t.Fatal(err)
	}
	adapter := &ttsClient{origin: origin, client: stub.Client(), token: fixtureTTSToken}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	promote := make(chan int, 1)
	result := make(chan error, 1)
	go func() {
		got, err := adapter.opus(ctx, synthesisRequest{
			identity: hash("fixture"), text: "猫の声。", voice: fixtureVoice, bufferMs: 15000, attempt: 1, promote: promote,
		})
		if err == nil && (!bytes.Equal(got.data, audio) || !got.fresh) {
			err = errors.New("Opus or synthesis freshness changed during relay")
		}
		result <- err
	}()

	// 最初のジョブを明示的に昇格し、ポーリングより先に低バッファ状態を設定する。
	first := awaitTTSSubmission(t, ctx, offered)
	promote <- 200
	second := awaitTTSSubmission(t, ctx, offered)
	if first.key != hash("fixture")+":1:0" || second.key != first.key ||
		first.request.BufferMs != 15000 || second.request.BufferMs != 200 ||
		first.request.Mode != "playback" || first.request.Speed != 1 || first.request.Language != "ja" ||
		first.request.Voice != fixtureVoice || first.request.Text != "猫の声。" ||
		first.request.DeadlineMs != second.request.DeadlineMs {
		t.Fatalf("unexpected first and promoted commands: %+v, %+v", first, second)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

// TestTTSReusedAudioIsNotFresh は完了済みキーと TTS キャッシュを新規合成から除外する。
func TestTTSReusedAudioIsNotFresh(t *testing.T) {
	hit, miss := true, false
	audio := append([]byte("OggS"), bytes.Repeat([]byte("x"), 24)...)
	audio = append(audio, []byte("OpusHead")...)
	audio = append(audio, bytes.Repeat([]byte("x"), 11)...)

	// 完了済みの同じキーでは、元の生成時に cache_hit=false でも今回の合成は行われない。
	for _, tc := range []struct {
		name, submittedState string
		cacheHit             *bool
	}{
		{"completed idempotent job", "succeeded", &miss},
		{"shared audio cache", "queued", &hit},
		{"legacy response without cache state", "queued", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case ttsJobsPath:
					w.WriteHeader(http.StatusAccepted)
					_ = json.NewEncoder(w).Encode(ttsJob{ID: fixtureTTSID, State: tc.submittedState, Format: "opus", CacheHit: tc.cacheHit})
				case ttsJobsPath + "/" + fixtureTTSID:
					_ = json.NewEncoder(w).Encode(ttsJob{ID: fixtureTTSID, State: "succeeded", Format: "opus", CacheHit: tc.cacheHit})
				case ttsJobsPath + "/" + fixtureTTSID + "/audio":
					w.Header().Set("Content-Type", "audio/ogg; codecs=opus")
					_, _ = w.Write(audio)
				default:
					http.NotFound(w, r)
				}
			}))
			defer stub.Close()
			origin, err := url.Parse(stub.URL)
			if err != nil {
				t.Fatal(err)
			}
			adapter := &ttsClient{origin: origin, client: stub.Client(), token: fixtureTTSToken}

			// 再利用された音声も正常に再生でき、新規合成のフラグだけが立たない。
			got, err := adapter.opus(t.Context(), synthesisRequest{identity: hash(tc.name), text: "猫の声。", voice: fixtureVoice})
			if err != nil || !bytes.Equal(got.data, audio) || got.fresh {
				t.Fatalf("wanted reusable audio without a fresh synthesis signal, got fresh=%v, err=%v", got.fresh, err)
			}
		})
	}
}

// awaitTTSSubmission は非同期リクエストがテストの期限内に届くことを要求する。
func awaitTTSSubmission(t *testing.T, ctx context.Context, offered <-chan submittedTTS) submittedTTS {
	t.Helper()
	select {
	case item := <-offered:
		return item
	case <-ctx.Done():
		t.Fatal("missing TTS POST")
		return submittedTTS{}
	}
}

// TestAsyncTTSOnlyCancelsKnownJob は合成要求を中断するとき、既に ID を確認したジョブだけに削除を送ることを確認する。
// 中断エラーと削除先の両方が期待どおりでなければ失敗する。
func TestAsyncTTSOnlyCancelsKnownJob(t *testing.T) {
	polled := make(chan struct{}, 1)
	deleted := make(chan string, 1)
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		active := ttsJob{ID: fixtureTTSID, Format: "opus", State: "running"}
		switch r.Method {
		case http.MethodGet:
			select {
			case polled <- struct{}{}:
			default:
			}
		case http.MethodDelete:
			deleted <- r.URL.Path
		}
		_ = json.NewEncoder(w).Encode(active)
	}))
	defer stub.Close()
	origin, err := url.Parse(stub.URL)
	if err != nil {
		t.Fatal(err)
	}
	adapter := &ttsClient{origin: origin, client: stub.Client(), token: fixtureTTSToken}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := adapter.opus(ctx, synthesisRequest{identity: hash("cancel"), text: "中断", voice: fixtureVoice})
		done <- err
	}()

	// 状態を問い合わせた合図を待つことで、中断前に対象ジョブの ID が分かっている状態を作る。
	select {
	case <-polled:
	case <-ctx.Done():
		t.Fatal("job was never polled")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}

	// 呼び出しの停止だけでは完了とせず、取り消しが既知の ID へ一度送られたことを確認する。
	select {
	case path := <-deleted:
		if path != ttsJobsPath+"/"+fixtureTTSID {
			t.Fatalf("wrong cancellation path: %s", path)
		}
	default:
		t.Fatal("known job was not cancelled")
	}
}

// TestFastAPITTSIntegration は隔離 FastAPI に本物の POST/GET を行い、Spring 側の保存境界に届く音声を検証する。
func TestFastAPITTSIntegration(t *testing.T) {
	origin := os.Getenv("NOVEL_TEST_TTS_URL")
	if origin == "" {
		t.Skip("isolated FastAPI TTS fixture is not configured")
	}
	ffmpeg := os.Getenv("NOVEL_TEST_TTS_FFMPEG")
	state := prepFixture(false)
	longText := strings.Repeat("長い文を分けます。", 20)
	digest := hash(longText)
	state.current.Parts[2].Text = longText
	state.current.Parts[2].TextHash = digest
	key := "kakuyomu:900719925474099300100:900719925474099300101|shared-audio|ja|0|" +
		digest + "|qwen-prepared-01-v1|qwen3-tts-0.6b-base-int4|opus-24k-v1"
	state.current.Parts[2].Identity = hash(key)
	var saved sync.Map

	// 管理者権限、R2 identity、公開待ち状態は最新 Spring の手順をモックする。
	spring := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer synthetic-admin" {
			http.Error(w, "admin authorization required", 403)
			return
		}
		if r.Method == http.MethodGet {
			if r.URL.Query().Get("contentType") != "audio/ogg" {
				http.Error(w, "invalid format", 400)
				return
			}
			current, _ := state.plan(r.Context(), r.Header, fixtureEpisode, fixtureVoice)
			_ = json.NewEncoder(w).Encode(map[string]any{"body": current})
			return
		}
		var input struct {
			Revision string `json:"revision"`
			Segment  string `json:"segmentId"`
			TextHash string `json:"textSha256"`
			Type     string `json:"contentType"`
			Audio    []byte `json:"audioBase64"`
		}
		if r.Method != http.MethodPut || json.NewDecoder(r.Body).Decode(&input) != nil ||
			input.Revision != "rev1" || input.Type != "audio/ogg" || !isOggOpus(input.Audio) {
			http.Error(w, "invalid upload", 400)
			return
		}
		current, _ := state.plan(r.Context(), r.Header, fixtureEpisode, fixtureVoice)
		position := partPosition(current.Parts, input.Segment, 0)
		if position < 0 || current.Parts[position].TextHash != input.TextHash {
			http.Error(w, "invalid part hash", 400)
			return
		}
		item := current.Parts[position]
		if _, exists := saved.LoadOrStore(item.Segment, input.Audio); exists {
			http.Error(w, "duplicate upload", 409)
			return
		}
		_ = state.upload(r.Context(), r.Header, fixtureEpisode, input.Revision, fixtureVoice, item, input.Audio)
		_ = json.NewEncoder(w).Encode(map[string]any{"body": map[string]string{"identity": item.Identity}})
	}))
	defer spring.Close()
	app, err := New(context.Background(), Config{
		BEURL: spring.URL, TTSOrigin: origin, TTSToken: os.Getenv("NOVEL_TEST_TTS_TOKEN"), FFmpegPath: ffmpeg,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 先頭の一片、シーク+先読み、同じ回の READY 再生を通常の Gin 経路で別々に実行する。
	path := "/internal/v1/novel-audio/prepare/kakuyomu/900719925474099300100/900719925474099300101"
	prepare := func(input string) preparationResult {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(input))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer synthetic-admin")
		res := httptest.NewRecorder()
		app.ServeHTTP(res, req)
		var result preparationResult
		if res.Code != http.StatusOK || json.Unmarshal(res.Body.Bytes(), &result) != nil {
			t.Fatalf("prepare: %d %s", res.Code, res.Body)
		}
		return result
	}
	common := `"revision":"rev1","voice":"qwen-prepared-01"`
	first := prepare("{" + common + `,"bufferMs":0}`)
	seek := prepare("{" + common + `,"segmentId":"c","lookAhead":1,"bufferMs":600}`)
	warm := prepare("{" + common + `,"bufferMs":15000}`)
	if len(first.Parts) != 1 || first.Parts[0].Disposition != "generated" || first.Published ||
		len(seek.Parts) != 2 || seek.Parts[0].Segment != "c" || seek.Parts[1].Segment != "d" ||
		len(warm.Parts) != 1 || warm.Parts[0].Disposition != "ready" {
		t.Fatalf("first=%+v seek=%+v warm=%+v", first, seek, warm)
	}

	// 上流の実 Opus と長文の結合結果をデコードし、任意指定がある場合は検証領域に保存する。
	for _, segment := range []string{"a", "c", "d"} {
		value, ok := saved.Load(segment)
		if !ok {
			t.Fatalf("segment %s not uploaded", segment)
		}
		data := value.([]byte)
		cmd := exec.Command(ffmpeg, "-hide_banner", "-loglevel", "error", "-f", "ogg", "-i", "pipe:0", "-f", "null", "-")
		cmd.Stdin = bytes.NewReader(data)
		cmd.Stdout = io.Discard
		if err := cmd.Run(); err != nil {
			t.Fatalf("decode segment %s: %v", segment, err)
		}
		if output := os.Getenv("NOVEL_TEST_MEDIA_OUT"); output != "" {
			if err := os.WriteFile(filepath.Join(output, segment+".ogg"), data, 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, text := range ttsTexts(longText) {
		if utf8.RuneCountInString(text) > ttsTextLimit {
			t.Fatal("long audio chunk exceeded contract")
		}
	}
}
