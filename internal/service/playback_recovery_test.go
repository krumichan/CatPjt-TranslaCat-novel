package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// recoveryWire は仮想時計で受付前の拒否、受付済みの 503、取得時の一時障害を区別する。
type recoveryWire func(*http.Request) (*http.Response, error)

func (wire recoveryWire) RoundTrip(req *http.Request) (*http.Response, error) {
	defer req.Body.Close()
	return wire(req)
}

// mockReply は応答本体を毎回新しくし、前の応答を再利用しない。
func mockReply(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

// recoveryClient は外部接続を持たない TTS クライアントを作る。
func recoveryClient(wire recoveryWire) *ttsClient {
	return &ttsClient{
		origin: &url.URL{Scheme: "http", Host: "fixture.invalid"},
		client: &http.Client{Transport: wire}, token: fixtureTTSToken,
	}
}

// TestRecoveryWire は同じ要求の応答だけを失い、同一キー・同一本文で登録済みの ID に戻る。
func TestRecoveryWire(t *testing.T) {
	for _, batch := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			var original []byte
			var key string
			var posts, accepted int
			gets := map[string]int{}
			path, count := ttsJobsPath, 1
			if batch {
				path, count = ttsJobsPath+"/batch", 2
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			var wire deliveryWire
			client := recoveryClient(func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodGet {
					gets[req.URL.Path]++
					if gets[req.URL.Path] == 1 {
						return mockReply(503, ""), nil
					}
					return wire.RoundTrip(req)
				}
				if req.Method != http.MethodPost || req.URL.Path != path {
					t.Fatal("unexpected fallback or cancellation")
				}
				payload, err := io.ReadAll(req.Body)
				if err != nil {
					t.Fatal(err)
				}
				posts++
				if posts == 1 {
					original, key = payload, req.Header.Get("Idempotency-Key")
					return mockReply(429, ""), nil
				}
				if key != req.Header.Get("Idempotency-Key") || !bytes.Equal(payload, original) {
					t.Fatal("request key, order, deadline or payload changed")
				}
				if posts == 2 {
					accepted++
					return mockReply(503, ""), nil
				}

				// 単独のヘッダーと、結合内で固定した各キー・絶対期限の両方を検査する。
				if !batch {
					var input ttsJobRequest
					if key != "first:0:0" || json.Unmarshal(payload, &input) != nil || input.DeadlineMs != deadline.UnixMilli() {
						t.Fatal("single receipt changed")
					}
					job, _ := json.Marshal(ttsJob{ID: fixtureTTSID, Format: "opus", State: "queued"})
					return mockReply(200, string(job)), nil
				}
				var input ttsBatchRequest
				if json.Unmarshal(payload, &input) != nil || len(input.Items) != count ||
					input.Items[0].Key != "first:0:0" || input.Items[1].Key != "second:0:0" ||
					input.Items[0].DeadlineMs != deadline.UnixMilli() || input.Items[1].DeadlineMs != deadline.UnixMilli() {
					t.Fatal("batch receipt changed")
				}
				req.Body = io.NopCloser(bytes.NewReader(payload))
				return wire.RoundTrip(req)
			})

			// 状態と音声本体の GET にも一度ずつ 503 を返し、受付のやり直しがないことを確認する。
			first := synthesisRequest{identity: "first", text: "先頭。", voice: fixtureVoice}
			if batch {
				results, err := client.submitBatch(ctx, []synthesisRequest{
					first, {identity: "second", text: "続き。", voice: fixtureVoice},
				})
				if err != nil {
					t.Fatal(err)
				}
				for _, result := range results {
					if clip, err := result(); err != nil || len(clip.data) == 0 {
						t.Fatalf("batch audio: %v", err)
					}
				}
			} else if clip, err := client.opus(ctx, first); err != nil || len(clip.data) == 0 {
				t.Fatalf("single audio: %v", err)
			}
			if posts != 3 || accepted != 1 || len(gets) != count*2 {
				t.Fatalf("posts=%d registered=%d paths=%d", posts, accepted, len(gets))
			}
			for _, n := range gets {
				if n != 2 {
					t.Fatal("incorrect GET retry count")
				}
			}
		})
	}
}

// TestRecoveryPartial は最初の保存だけ失敗しても残りの成功が別の合成キーを作らないことを確認する。
func TestRecoveryPartial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, store := batchFixture()
		speech := &batchSpeech{broken: 1}
		p := newPreparation(t.Context(), store, speech)
		first := store.current.Parts[0]
		if _, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, first); err == nil {
			t.Fatal("expected an initial failure")
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()

		// 自動再接続では単独に縮小しない。明示された新しい試行だけがその文を再作成できる。
		_, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, first)
		var stop *failure
		if !errors.As(err, &stop) || stop.code != "NOVEL_SHARED_TTS_JOB_TERMINAL" ||
			len(speech.sent) != 1 || len(speech.called) != 0 || len(store.uploads) != 3 {
			t.Fatalf("changed group accepted: err=%v single=%d", err, len(speech.called))
		}
		in.Attempt = 1
		_, err = p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, first)
		if err != nil || len(speech.called) != 1 || len(speech.sent) != 1 || len(store.uploads) != 4 {
			t.Fatal("explicit retry changed other clips")
		}
	})
}

// TestRecoveryBoundaries は受付前の中断・拒否、応答不明と期限切れに対して再送を止める。
func TestRecoveryBoundaries(t *testing.T) {
	for _, tc := range []struct {
		status, calls int
		limit         time.Duration
		cancel        bool
	}{
		{503, 1, 200 * time.Millisecond, false}, {503, 1, 5 * time.Second, true},
		{409, 1, 5 * time.Second, false}, {400, 1, 5 * time.Second, false},
		{0, 1, 5 * time.Second, false}, {429, 3, 5 * time.Second, false},
	} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), tc.limit)
			defer cancel()
			count := 0
			client := recoveryClient(func(req *http.Request) (*http.Response, error) {
				count++
				if tc.cancel {
					time.AfterFunc(100*time.Millisecond, cancel)
				}
				if tc.status == 0 {
					return nil, io.ErrUnexpectedEOF
				}
				return mockReply(tc.status, ""), nil
			})
			_, err := client.submit(ctx, "one", ttsJobRequest{})
			if err == nil || count != tc.calls {
				t.Fatalf("status=%d count=%d err=%v", tc.status, count, err)
			}
		})
	}
}

// TestRecoveryKeys は同じキーの再接続、競合するキー、保持上限と失効時刻を確認する。
func TestRecoveryKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, store := batchFixture()
		p := newPreparation(t.Context(), store, &batchSpeech{})
		parts := store.current.Parts[:2]
		inputs := []synthesisRequest{{identity: "x"}, {identity: "y"}}
		start := time.Now()

		check := func(want string) {
			t.Helper()
			original, cancel := context.WithTimeout(t.Context(), preparationTimeout)
			defer cancel()
			actual, stop, err := p.submissionContext(original, in, parts, inputs)
			if err != nil {
				if err.Error() != want {
					t.Fatalf("wanted %q but got %v", want, err)
				}
				return
			}
			defer stop()
			deadline, _ := actual.Deadline()
			if want != "" || !deadline.Equal(start.Add(preparationTimeout)) {
				t.Fatalf("unexpected acceptance or deadline extension %q %v", want, deadline)
			}
		}
		check("")
		time.Sleep(time.Second)
		check("")
		inputs[1].identity = "different"
		check("NOVEL_SHARED_TTS_JOB_TERMINAL")

		// 空きのない場合に古い有効な保護を捨てず、同じ組だけは照会可能とする。
		for i := len(p.recent); i < maxSubmissionKeys; i++ {
			p.recent[fmt.Sprint(i)] = submissionBinding{expires: start.Add(submissionRetention)}
		}
		in.Revision = "new"
		check("NOVEL_AUDIO_PREPARATION_BUSY")
		in.Revision = "rev1"
		inputs[1].identity = "y"
		check("")
		time.Sleep(preparationTimeout)
		check("NOVEL_SHARED_TTS_DEADLINE")
		time.Sleep(submissionRetention - preparationTimeout)
		start = time.Now()
		check("")
		if len(p.recent) != 2 {
			t.Fatal("expired bindings retained")
		}
	})
}

// TestRecoveryStorage は同じ保存試行の PUT と読み戻しだけを再送し、成功後に一度だけ READY を確定する。
func TestRecoveryStorage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, _, rows, saved, data := verifiedFixture()
		key := "novel/audio/v1/" + strings.Repeat("a", 64) + "/3.ogg"
		seen := map[string]int{}
		wire := recoveryWire(func(req *http.Request) (*http.Response, error) {
			payload, err := io.ReadAll(req.Body)
			if err != nil || req.URL.Path != "/fixture/"+key ||
				req.Method == http.MethodPut && !bytes.Equal(payload, data) {
				t.Fatal("object changed")
			}
			seen[req.Method]++
			if seen[req.Method] == 1 {
				return mockReply(503, ""), nil
			}
			return mockReply(200, string(data)), nil
		})
		n.objects = &nativeS3{
			origin: &url.URL{Scheme: "http", Host: "fixture.invalid"},
			config: NovelS3Config{Bucket: "fixture"}, client: &http.Client{Transport: wire},
		}
		proof := &verifiedPlayback{}
		err := n.commitPrepared(t.Context(), saved, key, data, proof)
		if err != nil || seen["PUT"] != 2 || seen["GET"] != 2 || rows.marked != 1 || !bytes.Equal(proof.data, data) {
			t.Fatalf("requests=%v marked=%d err=%v", seen, rows.marked, err)
		}
	})
}
