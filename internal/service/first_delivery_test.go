package service

import (
	"context"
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

type headWire struct {
	deliveryWire
	wrongID    bool
	headChecks int
}

// RoundTrip は同じ照会に載った確定音声と別 ID からの混入を再現する。
func (w *headWire) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Header.Get("X-Novel-Delivery") == "head" {
		w.headChecks++
		id := fmt.Sprintf("%032x", 1)
		if w.wrongID {
			id = fmt.Sprintf("%032x", 2)
		}
		h := make(http.Header)
		h.Set("X-Novel-Job", id)
		h.Set("X-Novel-Cache", "miss")
		h.Set("Content-Type", "audio/ogg; codecs=opus")
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader("OggS" + strings.Repeat("x", 24) + "OpusHead" + strings.Repeat("x", 11)))}, nil
	}
	return w.deliveryWire.RoundTrip(req)
}

// TestHeadDelivery は先頭の追加ダウンロードがなく、ID 違反では一切配信しないことを確認する。
func TestHeadDelivery(t *testing.T) {
	for _, wrong := range []bool{false, true} {
		wire := &headWire{wrongID: wrong}
		client := &ttsClient{origin: &url.URL{Scheme: "http", Host: "fixture.invalid"}, client: &http.Client{Transport: wire}, token: fixtureTTSToken}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		get, err := client.submitBatch(ctx, []synthesisRequest{{identity: "a"}, {identity: "b"}})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		clip, err := get[0]()
		cancel()

		if wire.headChecks != 1 || wire.downloads.Load() != 0 || wire.posts.Load() != 1 || (err != nil) != wrong || clip.fresh == wrong || (len(clip.data) > 0) == wrong {
			t.Fatalf("wrong=%v checks=%d downloads=%d err=%v", wrong, wire.headChecks, wire.downloads.Load(), err)
		}
	}
}

type notifiedSpeech struct{ batchSpeech }

// submitBatch は GPU 通知後、確定が最初の HTTP 応答期限をまたぐケースを作る。
func (s *notifiedSpeech) submitBatch(ctx context.Context, inputs []synthesisRequest) ([]awaitAudio, error) {
	get, err := s.batchSpeech.submitBatch(ctx, inputs)
	go func() { time.Sleep(16 * time.Second); inputs[0].providerReady() }()
	return get, err
}

// TestHeadCommitWindow は確定待ちだけを同じ接続に保ち、長い保存には従来の再接続を許す。
func TestHeadCommitWindow(t *testing.T) {
	for _, delay := range []time.Duration{19 * time.Second, 27 * time.Second} {
		synctest.Test(t, func(t *testing.T) {
			in, store := batchFixture()
			speech := &notifiedSpeech{batchSpeech{firstDelay: delay}}
			p := newPreparation(t.Context(), store, speech)
			head := store.current.Parts[0]
			start := time.Now()
			got, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, head)

			if delay > 24*time.Second {
				var f *failure
				if !errors.As(err, &f) || f.code != "NOVEL_SHARED_TTS_PENDING" || time.Since(start) != 24*time.Second {
					t.Fatalf("unbounded wait %v %v", time.Since(start), err)
				}
				got, err = p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, head)
			}
			if err != nil || !got.fresh || time.Since(start) != delay || len(speech.sent) != 1 || len(store.uploads) != 1 {
				t.Fatalf("delay %v elapsed %v err %v", delay, time.Since(start), err)
			}
			time.Sleep(4 * time.Second)
			synctest.Wait()
			if len(store.uploads) != 4 || len(p.pending) != 0 {
				t.Fatal("unfinished group")
			}
		})
	}
}
