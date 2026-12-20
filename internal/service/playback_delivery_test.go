package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// deliveryWire は待機中に完了した後続音声を仮想時計で返す。
type deliveryWire struct {
	posts, checks, downloads atomic.Int32
	slowFollower             bool
	followerChecks           atomic.Int32
}

// RoundTrip は合成を追加せずに受領済みのキーだけでダウンロードできることを確認する。
func (w *deliveryWire) RoundTrip(req *http.Request) (*http.Response, error) {
	response := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header)}
	var body bytes.Buffer
	switch {
	case req.Method == http.MethodPost && req.URL.Path == ttsJobsPath+"/batch":
		w.posts.Add(1)
		var command ttsBatchRequest
		if err := json.NewDecoder(req.Body).Decode(&command); err != nil {
			return nil, err
		}
		items := make([]map[string]string, len(command.Items))
		for i, item := range command.Items {
			items[i] = map[string]string{
				"key": item.Key, "job_id": fmt.Sprintf("%032x", i+1), "format": "opus", "state": "queued",
			}
		}
		_ = json.NewEncoder(&body).Encode(map[string]any{"items": items})
	case req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/audio"):
		w.downloads.Add(1)
		response.Header.Set("Content-Type", "audio/ogg; codecs=opus")
		body.WriteString("OggS" + strings.Repeat("x", 24) + "OpusHead" + strings.Repeat("x", 11))
	case req.Method == http.MethodGet:
		w.checks.Add(1)
		id := strings.TrimPrefix(req.URL.Path, ttsJobsPath+"/")
		miss := false
		state := "succeeded"
		if w.slowFollower && id == fmt.Sprintf("%032x", 2) && w.followerChecks.Add(1) == 1 {
			state = "running"
		}
		_ = json.NewEncoder(&body).Encode(ttsJob{ID: id, Format: "opus", State: state, CacheHit: &miss})
	default:
		return nil, fmt.Errorf("unexpected request method %s", req.Method)
	}
	response.Body = io.NopCloser(&body)
	return response, nil
}

// TestBatchDeliveryDelay は受付から最初の照会までの間隔を後続の各スロットで重複計上しない。
func TestBatchDeliveryDelay(t *testing.T) {
	t.Run("complete", func(t *testing.T) {
		checkDeliveryDelay(t, false, 200*time.Millisecond, maxPlaybackBatch)
	})
	t.Run("still encoding", func(t *testing.T) {
		checkDeliveryDelay(t, true, 400*time.Millisecond, maxPlaybackBatch+1)
	})
}

// checkDeliveryDelay は後続の初回照会だけを早め、未完了の再照会間隔を維持することを確認する。
func checkDeliveryDelay(t *testing.T, slow bool, expected time.Duration, checks int32) {
	synctest.Test(t, func(t *testing.T) {
		wire := &deliveryWire{slowFollower: slow}
		client := &ttsClient{
			origin: &url.URL{Scheme: "http", Host: "fixture.invalid"},
			client: &http.Client{Transport: wire}, token: fixtureTTSToken,
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		parts := make([]synthesisRequest, maxPlaybackBatch)
		for i := range parts {
			parts[i].identity = fmt.Sprint(i)
		}

		// 先頭と後続は同じ受付時刻を使う。未完了応答を返す場合だけ二度目の照会を待つ。
		start := time.Now()
		receivers, err := client.submitBatch(ctx, parts)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan bool, len(parts))
		for _, receive := range receivers {
			go func() {
				clip, err := receive()
				done <- err == nil && clip.fresh
			}()
		}
		for range parts {
			if !<-done {
				t.Fatal("lost receipt or audio")
			}
		}

		// 後続を早めるために再送・余分な照会をしない。
		elapsed := time.Since(start)
		t.Logf("batch=%d all received=%v submissions=%d checks=%d downloads=%d",
			len(parts), elapsed, wire.posts.Load(), wire.checks.Load(), wire.downloads.Load())
		if elapsed != expected || wire.posts.Load() != 1 ||
			wire.checks.Load() != checks || wire.downloads.Load() != maxPlaybackBatch {
			t.Fatal("unexpected receipt delay or request count")
		}
	})
}

// TestPlaybackPartWindow は既存の保存キー、空白行、複数パートと先読みの境界を全体計画と照合する。
func TestPlaybackPartWindow(t *testing.T) {
	source := nativeSource{Segments: []nativeSegment{
		{ID: "a", Plain: "出発。"},
		{ID: "b", Plain: strings.Repeat("猫", 401)},
		{ID: "gap", Plain: "\u3000\t"},
		{ID: "c", Plain: "出発。"},
		{ID: "d", Plain: "帰宅。"},
	}}
	all := nativeParts(fixtureEpisode, source, fixtureVoice)
	if len(all) != 5 {
		t.Fatal("unexpected full plan")
	}

	// 保存は対象文だけを使う。先読みでは直前の複数パートを残し、空白だけを飛ばす。
	for _, tc := range []struct {
		id       string
		previous bool
		want     []part
	}{
		{"a", true, all[:1]}, {"b", false, all[1:3]}, {"c", true, all[1:4]},
		{"c", false, all[3:4]}, {"d", true, all[3:]}, {"gap", false, nil}, {"other", true, nil},
	} {
		got := playbackParts(fixtureEpisode, source, fixtureVoice, tc.id, tc.previous)
		if !slices.Equal(got, tc.want) {
			t.Fatalf("window mismatch id=%s previous=%v", tc.id, tc.previous)
		}
	}
}

// BenchmarkPlaybackPartWindow は約三千字の回で最後の一文を保存・照合する際の分割費用を比較する。
func BenchmarkPlaybackPartWindow(b *testing.B) {
	source := nativeSource{Segments: make([]nativeSegment, 150)}
	for i := range source.Segments {
		source.Segments[i] = nativeSegment{ID: fmt.Sprint(i), Plain: fmt.Sprintf("%03d%s", i, strings.Repeat("猫", 17))}
	}

	// 同じ生成規則と末尾の ID を使い、全体計画と単一文の生成だけを比較する。
	b.Run("full", func(b *testing.B) {
		for b.Loop() {
			items := nativeParts(fixtureEpisode, source, fixtureVoice)
			partPosition(items, "149", 0)
		}
	})
	b.Run("one", func(b *testing.B) {
		for b.Loop() {
			items := playbackParts(fixtureEpisode, source, fixtureVoice, "149", false)
			partPosition(items, "149", 0)
		}
	})
}
