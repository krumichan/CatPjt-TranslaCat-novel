package service

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// boundarySpeech は分割と保存を異なる時刻で通知する。
type boundarySpeech struct {
	fixtureSpeech
	starts []time.Duration
	start  time.Time
}

// submitBatch は各組の先頭だけが PCM 完了を通知し、後続の変換は後から終わる。
func (s *boundarySpeech) submitBatch(ctx context.Context, inputs []synthesisRequest) ([]awaitAudio, error) {
	s.starts = append(s.starts, time.Since(s.start))
	receives := make([]awaitAudio, len(inputs))
	for i, input := range inputs {
		receives[i] = func() (opusSynthesis, error) {
			time.Sleep(4 * time.Second)
			if i == 0 {
				input.providerReady()
			}
			time.Sleep(time.Duration(i+2) * time.Second)
			return opusSynthesis{data: []byte(input.text), fresh: true}, ctx.Err()
		}
	}
	return receives, nil
}

// TestBatchBoundaryOverlap は分割後・保存前の受付、逆順の到着、再照会の合流を確認する。
func TestBatchBoundaryOverlap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, store := batchFixture()
		first.batchNext = []string{"b"}
		parts := append([]part(nil), store.current.Parts...)
		speech := &boundarySpeech{start: time.Now()}
		n := &nativeNovel{preparer: newPreparation(t.Context(), store, speech), audioStore: &verifiedRows{}}
		next := first
		next.batchHead = "a"
		next.batchNext = []string{"d"}
		replies := make(chan error, 3)
		follow := func(in preparationRequest) {
			if err := n.awaitBatchBoundary(t.Context(), &in, parts[1], parts[2]); err != nil {
				replies <- err
				return
			}
			_, err := n.preparer.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, parts[2])
			replies <- err
		}

		// 後続が先着しても先行合成が完了するまで新しい GPU 要求は出さない。
		go follow(next)
		time.Sleep(100 * time.Millisecond)
		go func() {
			_, err := n.preparer.obtain(t.Context(), fixtureAuth(), fixtureEpisode, first, parts[0])
			replies <- err
		}()
		time.Sleep(time.Second)
		synctest.Wait()
		if len(speech.starts) != 1 {
			t.Fatalf("early starts=%v", speech.starts)
		}

		// 異なる所有者、版、先頭、非末尾を拒否する。
		for i := range 4 {
			bad, tail := next, parts[1]
			switch i {
			case 0:
				bad.actor++
			case 1:
				bad.Revision = "different"
			case 2:
				bad.batchHead = "other"
			case 3:
				tail = parts[0]
			}
			if err := n.awaitBatchBoundary(t.Context(), &bad, tail, parts[2]); err == nil || err.Error() != "NOVEL_AUDIO_READ_AHEAD_UNAVAILABLE" {
				t.Fatalf("unsafe overlap %d: %v", i, err)
			}
		}

		// 保存は未完了でも二組目を一度だけ受け付ける。
		time.Sleep(4 * time.Second)
		synctest.Wait()
		if len(speech.starts) != 2 || speech.starts[1]-speech.starts[0] != 4*time.Second || len(store.uploads) != 0 {
			t.Fatalf("starts=%v writes=%v", speech.starts, store.uploads)
		}
		time.Sleep(3 * time.Second)
		go follow(next)
		for range 3 {
			if err := <-replies; err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if len(speech.starts) != 2 || len(store.uploads) != 4 {
			t.Fatalf("starts=%v writes=%v", speech.starts, store.uploads)
		}
	})
}

// TestBatchBoundaryTimeout は先頭の長い待ちで後続の合成期限を消費せず、未受付で戻ることを確認する。
func TestBatchBoundaryTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, store := batchFixture()
		in.batchNext = []string{"b"}
		speech := &batchSpeech{firstDelay: 25 * time.Second}
		n := &nativeNovel{preparer: newPreparation(t.Context(), store, speech), audioStore: &verifiedRows{}}
		parts := append([]part(nil), store.current.Parts...)
		go func() {
			_, _ = n.preparer.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, parts[0])
		}()
		synctest.Wait()

		next := in
		next.batchHead = "a"
		start := time.Now()
		err := n.awaitBatchBoundary(t.Context(), &next, parts[1], parts[2])
		if err == nil || err.Error() != "NOVEL_AUDIO_READ_AHEAD_UNAVAILABLE" || time.Since(start) != playbackWait || len(speech.sent) != 1 {
			t.Fatalf("err=%v elapsed=%v count=%d", err, time.Since(start), len(speech.sent))
		}
	})
}
