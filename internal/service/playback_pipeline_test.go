package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// playbackSteps は GPU 完了と変換完了を分離し、同じ作業の再照会を識別する。
type playbackSteps struct {
	starts    []time.Duration
	start     time.Time
	synthesis time.Duration
	encoding  time.Duration
}

// opus は GPU 処理が成功した時点で通知し、変換後にのみ結果を返す。
func (s *playbackSteps) opus(ctx context.Context, req synthesisRequest) (opusSynthesis, error) {
	s.starts = append(s.starts, time.Since(s.start))
	select {
	case <-time.After(s.synthesis):
		req.providerReady()
	case <-ctx.Done():
		return opusSynthesis{}, ctx.Err()
	}

	// 通知しただけでは永続化・配信の対象にならない。
	select {
	case <-time.After(s.encoding):
		return opusSynthesis{data: []byte("synthetic"), fresh: true}, nil
	case <-ctx.Done():
		return opusSynthesis{}, ctx.Err()
	}
}

// TestPlaybackPipeline は逆順に到着した二件が順番どおり合成され、後続の照会も同じ作業に参加することを確認する。
func TestPlaybackPipeline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := prepFixture(false)
		speech := &playbackSteps{start: time.Now(), synthesis: 7 * time.Second, encoding: 2 * time.Second}
		service := &nativeNovel{preparer: newPreparation(t.Context(), store, speech), audioStore: &verifiedRows{}}
		current, next := store.current.Parts[0], store.current.Parts[1]
		request := preparationRequest{Revision: "rev1", Voice: fixtureVoice, poll: true, actor: 12}
		results := make(chan error, 3)

		// 後続が先に届いても合成を起動せず、先頭の登録を待つ。
		for range 2 {
			go func(in preparationRequest) {
				if err := service.awaitPlayback(t.Context(), &in, current, next); err != nil {
					results <- err
					return
				}
				_, err := service.preparer.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, next)
				results <- err
			}(request)
		}
		time.Sleep(100 * time.Millisecond)
		go func() {
			_, err := service.preparer.obtain(t.Context(), fixtureAuth(), fixtureEpisode, request, current)
			results <- err
		}()

		// 先行の変換中に GPU を次の一件だけに渡し、保存・配信はまだ確定しない。
		time.Sleep(8 * time.Second)
		synctest.Wait()
		if len(speech.starts) != 2 || speech.starts[1]-speech.starts[0] != 7*time.Second || len(store.uploads) != 0 || len(results) != 0 {
			t.Fatalf("starts=%v writes=%v replies=%d", speech.starts, store.uploads, len(results))
		}
		for range 3 {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		if len(speech.starts) != 2 || strings.Join(store.uploads, ",") != "a,b" || len(service.preparer.pending) != 0 {
			t.Fatalf("starts=%v writes=%v", speech.starts, store.uploads)
		}
	})
}

// TestPlaybackPipelineWindow は一回の応答期限を共有し、先行待ちで後続の実行を重複させない。
func TestPlaybackPipelineWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := prepFixture(false)
		speech := &playbackSteps{start: time.Now(), synthesis: 12 * time.Second, encoding: 2 * time.Second}
		n := &nativeNovel{preparer: newPreparation(t.Context(), store, speech), audioStore: &verifiedRows{}}
		current, next := store.current.Parts[0], store.current.Parts[1]
		request := preparationRequest{Revision: "rev1", Voice: fixtureVoice, poll: true, actor: 12}
		result := make(chan error, 1)
		go func(in preparationRequest) {
			_, err := n.preparer.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, current)
			result <- err
		}(request)
		synctest.Wait()

		// 先行で 12 秒を消費したら後続は 6 秒だけ待つ。中間応答は合成の失敗ではない。
		follow := request
		if err := n.awaitPlayback(t.Context(), &follow, current, next); err != nil {
			t.Fatal(err)
		}
		_, err := n.preparer.obtain(t.Context(), fixtureAuth(), fixtureEpisode, follow, next)
		var problem *failure
		if !errors.As(err, &problem) || problem.code != "NOVEL_SHARED_TTS_PENDING" ||
			time.Since(speech.start) != 18*time.Second || len(speech.starts) != 2 {
			t.Fatalf("err=%v elapsed=%v starts=%v", err, time.Since(speech.start), speech.starts)
		}

		// 先行が保存済みになった後、同じ後続キーのまま再照会する。
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		n.audioStore = &verifiedRows{row: nativeAsset{State: "READY"}}
		follow = request
		if err := n.awaitPlayback(t.Context(), &follow, current, next); err != nil {
			t.Fatal(err)
		}
		_, err = n.preparer.obtain(t.Context(), fixtureAuth(), fixtureEpisode, follow, next)
		if err != nil || len(speech.starts) != 2 || len(store.uploads) != 2 {
			t.Fatalf("err=%v calls=%d writes=%v", err, len(speech.starts), store.uploads)
		}
	})
}

// TestPlaybackPipelineBoundary は所有者・版・区間・依存関係が一致しない場合の早期受付を禁止する。
func TestPlaybackPipelineBoundary(t *testing.T) {
	for _, tc := range []struct {
		name      string
		change    func(*flight, *preparationRequest, *part, *verifiedRows)
		wantEarly bool
	}{
		{"matching", func(*flight, *preparationRequest, *part, *verifiedRows) {}, true},
		{"another user", func(_ *flight, r *preparationRequest, _ *part, _ *verifiedRows) { r.actor++ }, false},
		{"different revision", func(_ *flight, r *preparationRequest, _ *part, _ *verifiedRows) { r.Revision = "other" }, false},
		{"same content elsewhere", func(_ *flight, _ *preparationRequest, a *part, _ *verifiedRows) { a.Segment = "alias" }, false},
		{"owner disconnected", func(w *flight, _ *preparationRequest, _ *part, _ *verifiedRows) { w.playback.listeners = 0 }, false},
		{"grandparent not ready", func(w *flight, _ *preparationRequest, _ *part, _ *verifiedRows) { w.playback.previous = "older" }, false},
		{"grandparent ready", func(w *flight, _ *preparationRequest, _ *part, s *verifiedRows) {
			w.playback.previous = "older"
			s.row.State = "READY"
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := prepFixture(false)
				rows := &verifiedRows{}
				n := &nativeNovel{preparer: newPreparation(t.Context(), store, nil), audioStore: rows}
				a, b := store.current.Parts[0], store.current.Parts[1]
				req := preparationRequest{Revision: "rev1", Voice: fixtureVoice, poll: true, actor: 12}
				work := &flight{owner: 12, done: make(chan struct{}), playback: &playbackFlight{
					segment: a.Segment, revision: "rev1", ready: make(chan struct{}), listeners: 1,
				}}
				n.preparer.pending[a.Identity] = work
				tc.change(work, &req, &a, rows)
				close(work.playback.ready)

				// 合成が終わっても無条件で次に進ませない。待機が期限に到達しても合成枠は取らない。
				err := n.awaitPlayback(t.Context(), &req, a, b)
				if tc.wantEarly {
					if err != nil || req.overlap != work {
						t.Fatalf("request lost its release, err=%v", err)
					}
				} else if err == nil || req.overlap != nil {
					t.Fatalf("unauthorized early release, err=%v", err)
				}
				if len(n.preparer.slots) != 0 || work.waiters != 0 {
					t.Fatal("waiting consumed a slot or retained predecessor")
				}
			})
		})
	}
}

// TestPlaybackPipelineCancellation は古いクライアント・切断・先行失敗で新しい合成を許可しない。
func TestPlaybackPipelineCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := prepFixture(false)
		n := &nativeNovel{preparer: newPreparation(t.Context(), store, nil), audioStore: &verifiedRows{}}
		a, b := store.current.Parts[0], store.current.Parts[1]
		work := &flight{owner: 12, done: make(chan struct{})}
		n.preparer.pending[a.Identity] = work
		req := preparationRequest{Revision: "rev1", Voice: fixtureVoice, actor: 12}
		start := time.Now()

		// 試行番号を省いた場合は従来どおり 5 秒で通常の取得経路に戻せる。
		err := n.awaitPlayback(t.Context(), &req, a, b)
		if err == nil || err.Error() != "NOVEL_AUDIO_READ_AHEAD_UNAVAILABLE" || time.Since(start) != 5*time.Second {
			t.Fatalf("legacy response err=%v elapsed=%v", err, time.Since(start))
		}
		req.poll = true
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := n.awaitPlayback(ctx, &req, a, b); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled wait err=%v", err)
		}

		// 失敗確定時の再照会は決して後続合成を起動しない。
		work.err = errors.New("failed")
		close(work.done)
		err = n.awaitPlayback(t.Context(), &req, a, b)
		if err == nil || err.Error() != "NOVEL_AUDIO_READ_AHEAD_UNAVAILABLE" || req.overlap != nil || len(n.preparer.pending) != 1 {
			t.Fatalf("predecessor failure err=%v", err)
		}
	})
}

// TestPlaybackPipelineTTS は有効な最終チャンクの照会だけから通知を受け取る。
func TestPlaybackPipelineTTS(t *testing.T) {
	var checks, posts atomic.Int32
	audio := append([]byte("OggS"), bytes.Repeat([]byte("x"), 24)...)
	audio = append(audio, []byte("OpusHead")...)
	audio = append(audio, bytes.Repeat([]byte("x"), 11)...)
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		job := ttsJob{ID: fixtureTTSID, Format: "opus", State: "running", ProviderReady: true}
		switch r.URL.Path {
		case ttsJobsPath:
			posts.Add(1)
			w.WriteHeader(http.StatusAccepted)
		case ttsJobsPath + "/" + fixtureTTSID:
			switch checks.Add(1) {
			case 2:
				job.State = "succeeded"
			case 3:
				job.State = "queued"
			case 4:
				job.ProviderReady = false
			case 7:
				job.State = "failed"
			}
		case ttsJobsPath + "/" + fixtureTTSID + "/audio":
			w.Header().Set("Content-Type", "audio/ogg; codecs=opus")
			_, _ = w.Write(audio)
			return
		default:
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(job)
	}))
	defer stub.Close()
	origin, err := url.Parse(stub.URL)
	if err != nil {
		t.Fatal(err)
	}
	adapter := &ttsClient{origin: origin, client: stub.Client(), token: fixtureTTSToken}

	// 通知後に変換失敗となっても未完成な音声を返さない。複数の状態通知は一度にまとめる。
	var observed []int32
	result, err := adapter.opus(t.Context(), synthesisRequest{
		identity: hash("split"), text: strings.Repeat("猫", ttsTextLimit+1), voice: fixtureVoice,
		providerReady: func() { observed = append(observed, checks.Load()) },
	})
	if err == nil || err.Error() != "NOVEL_SHARED_TTS_JOB_TERMINAL" || len(result.data) != 0 ||
		posts.Load() != 2 || len(observed) != 1 || observed[0] != 5 {
		t.Fatalf("err=%v posts=%d notifications=%v", err, posts.Load(), observed)
	}
}
