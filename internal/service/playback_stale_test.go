package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestStaleTerminalGate は期限と終了を両方確認できた過去の受付だけを復旧対象にする。
func TestStaleTerminalGate(t *testing.T) {
	past := time.Now().Add(-time.Minute).UnixMilli()
	next := time.Now().Add(playbackTimeout).UnixMilli()
	for _, state := range []string{"failed", "expired", "cancelled", "running", "queued", "succeeded", "unknown"} {
		job := ttsJob{State: state, DeadlineMs: past, FinishedMs: past}
		want := state == "failed" || state == "expired" || state == "cancelled"
		if job.staleTerminal(next) != want || job.staleTerminal(past) {
			t.Fatalf("invalid decision for %s", state)
		}
		job.DeadlineMs = next
		if job.staleTerminal(next) {
			t.Fatal("active deadline was reset")
		}
		job.DeadlineMs = past
		job.FinishedMs = 0
		if job.staleTerminal(next) {
			t.Fatal("missing terminal timestamp accepted")
		}
	}
}

// TestPlaybackStaleGroup は同時に入場しても同じ修復キーを使い、正常な文を再合成しないことを確認する。
func TestPlaybackStaleGroup(t *testing.T) {
	// 第一文だけが期限切れの失敗。第二文の成功は保持し、第三文は進行中のままとする。
	var mu sync.Mutex
	receipts := map[string]int{}
	expired := time.Now().Add(-time.Hour).UnixMilli()
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req ttsBatchRequest
		if r.Method != "POST" || r.URL.Path != ttsJobsPath+"/batch" || json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Items) != 3 {
			t.Error("unexpected call")
			http.Error(w, "invalid", 400)
			return
		}
		keys := []string{}
		rows := []map[string]any{}
		for i, item := range req.Items {
			keys = append(keys, item.Key)
			state := []string{"failed", "succeeded", "running"}[i]
			if item.Key == "a:1:0" {
				state = "queued"
			}
			rows = append(rows, map[string]any{"key": item.Key, "job_id": strings.Repeat(string(rune('a'+i)), 32),
				"state": state, "format": "opus", "deadline_ms": expired, "finished_ms": expired})
		}
		mu.Lock()
		receipts[strings.Join(keys, ",")]++
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"items": rows})
	}))
	defer stub.Close()
	origin, err := url.Parse(stub.URL)
	if err != nil {
		t.Fatal(err)
	}
	client := &ttsClient{origin: origin, client: stub.Client(), token: fixtureTTSToken}
	ctx, cancel := context.WithTimeout(t.Context(), playbackTimeout)
	defer cancel()

	// 二つのタブから同じ要求を送り、冪等キーの組を比較する。
	parts := []synthesisRequest{{identity: "a", playback: true}, {identity: "b", playback: true}, {identity: "c", playback: true}}
	var tabs sync.WaitGroup
	for range 2 {
		tabs.Go(func() {
			receivers, err := client.submitBatch(ctx, parts)
			if err != nil || len(receivers) != 3 {
				t.Errorf("submission: %v", err)
			}
		})
	}
	tabs.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(receipts) != 2 || receipts["a:0:0,b:0:0,c:0:0"] != 2 || receipts["a:1:0,b:0:0,c:0:0"] != 2 {
		t.Fatalf("unexpected keys %v", receipts)
	}
}

// TestPlaybackStaleSingle は単独音声の失敗履歴を辿り、新しい試行が失敗しても連続生成しない。
func TestPlaybackStaleSingle(t *testing.T) {
	var mu sync.Mutex
	keys := []string{}
	past := time.Now().Add(-time.Minute).UnixMilli()
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req ttsJobRequest
		if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Error("unexpected request")
			return
		}
		key := r.Header.Get("Idempotency-Key")
		mu.Lock()
		keys = append(keys, key)
		mu.Unlock()
		deadline := past
		if key == "one:2:0" {
			deadline = req.DeadlineMs
		}
		_ = json.NewEncoder(w).Encode(ttsJob{ID: fixtureTTSID, State: "failed", Format: "opus", DeadlineMs: deadline, FinishedMs: past})
	}))
	defer stub.Close()
	origin, err := url.Parse(stub.URL)
	if err != nil {
		t.Fatal(err)
	}

	client := &ttsClient{origin: origin, client: stub.Client(), token: fixtureTTSToken}
	_, err = client.opus(t.Context(), synthesisRequest{identity: "one", playback: true, text: "空。", voice: fixtureVoice})

	mu.Lock()
	defer mu.Unlock()
	if err == nil || err.Error() != "NOVEL_SHARED_TTS_JOB_TERMINAL" || strings.Join(keys, ",") != "one:0:0,one:1:0,one:2:0" {
		t.Fatalf("unexpected attempts %v, err=%v", keys, err)
	}
}
