package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// TestPlaybackWaitRequest は省略と明示的な 0 を区別し、再照会中に試行番号を増やさない。
func TestPlaybackWaitRequest(t *testing.T) {
	for _, tc := range []struct {
		data    string
		poll    bool
		attempt int
	}{
		{"{}", false, 0},
		{`{"retryAttempt":0}`, true, 0},
		{`{"retryAttempt":1}`, true, 1},
	} {
		var in nativePlayback
		if err := json.Unmarshal([]byte(tc.data), &in); err != nil {
			t.Fatal(err)
		}

		// 既存の共有キーを変えずに、待機中の応答を受け取れる要求だけを区別する。
		req := in.playbackRequest()
		if req.poll != tc.poll || req.Attempt != tc.attempt {
			t.Fatalf("incorrect attempt mapping for %s", tc.data)
		}
	}
}

// delayedSpeech は一度の受付のまま、実時間を使わずに長い外部待機を再現する。
type delayedSpeech struct {
	delay     time.Duration
	requests  []synthesisRequest
	cancelled int
}

// opus はキャンセルされた場合に保存可能な結果を返さない。
func (s *delayedSpeech) opus(ctx context.Context, in synthesisRequest) (opusSynthesis, error) {
	s.requests = append(s.requests, in)
	select {
	case <-ctx.Done():
		s.cancelled++
		return opusSynthesis{}, ctx.Err()
	case <-time.After(s.delay):
		return opusSynthesis{data: []byte("fixture"), fresh: true}, nil
	}
}

// TestPlaybackWaitRejoins は Core の一回の待ち時間を超えても、同一の作業と試行番号を維持する。
func TestPlaybackWaitRejoins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := prepFixture(false)
		speech := &delayedSpeech{delay: 65 * time.Second}
		p := newPreparation(t.Context(), store, speech)
		in := preparationRequest{Revision: "rev1", Voice: fixtureVoice, Attempt: 1, poll: true}
		item := store.current.Parts[0]

		// 接続ごとに待機中を受け取り、次の要求が到着するまでの通信時間も進める。
		for i := 0; i < 3; i++ {
			before := time.Now()
			_, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, item)
			var problem *failure
			if !errors.As(err, &problem) || problem.status != 409 || problem.code != "NOVEL_SHARED_TTS_PENDING" || !problem.retryable {
				t.Fatalf("request %d expected pending, got %v", i, err)
			}
			if time.Since(before) != 18*time.Second {
				t.Fatal("unexpected response window")
			}
			time.Sleep(time.Second)
		}

		// 最後の応答だけが音声を含む。二度目以降の要求は再合成しない。
		result, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, item)
		if err != nil || !result.fresh || len(speech.requests) != 1 || speech.requests[0].attempt != 1 || len(store.uploads) != 1 {
			t.Fatalf("result=%+v err=%v requests=%d writes=%d", result, err, len(speech.requests), len(store.uploads))
		}
	})
}

// TestPlaybackWaitAbandoned は次の照会が来ないときに短い猶予で一度だけ停止する。
func TestPlaybackWaitAbandoned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := prepFixture(false)
		speech := &delayedSpeech{delay: 65 * time.Second}
		p := newPreparation(t.Context(), store, speech)
		in := preparationRequest{Revision: "rev1", Voice: fixtureVoice, poll: true}
		_, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, store.current.Parts[0])
		if err == nil {
			t.Fatal("expected bounded response")
		}

		// 画面が閉じて再接続しない場合、未完了音声を発行しない。
		time.Sleep(12*time.Second - time.Millisecond)
		synctest.Wait()
		if speech.cancelled != 0 || len(p.pending) != 1 {
			t.Fatal("reconnect grace ended early")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if speech.cancelled != 1 || len(store.uploads) != 0 || len(p.pending) != 0 {
			t.Fatal("abandoned synthesis was kept")
		}
	})
}

// TestPlaybackWaitLegacy は待機の継続に対応しない旧クライアントへの中間応答を防ぐ。
func TestPlaybackWaitLegacy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := prepFixture(false)
		speech := &delayedSpeech{delay: 24 * time.Second}
		p := newPreparation(t.Context(), store, speech)
		in := preparationRequest{Revision: "rev1", Voice: fixtureVoice}
		result, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, store.current.Parts[0])
		if err != nil || !result.fresh || len(store.uploads) != 1 {
			t.Fatal("legacy single request failed")
		}
	})
}
