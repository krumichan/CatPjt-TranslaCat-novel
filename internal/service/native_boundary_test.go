package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"translacat/novel/internal/adapters/mysqltranslation"
	"translacat/novel/internal/narration"
)

// TestNovelVoicePolicy は保存設定の別名を合成要求へ誤適用せず、未対応の言語を拒否することを確認する。
func TestNovelVoicePolicy(t *testing.T) {
	for _, id := range []string{"fish-audio-01", "fish-audio-02"} {
		family, code := narration.VoiceFamily(id, "ja")
		if code != "" || family != "fish" {
			t.Fatal("legacy Fish synthesis changed")
		}
		if _, code = narration.VoiceFamily(id, "en"); code == "" {
			t.Fatal("English Fish playback accepted")
		}
	}

	// 不明な音声や日本語専用の音声を、既定の音声として合成しない。
	for _, id := range []string{"unknown", "qwen-prepared-01"} {
		if _, code := narration.VoiceFamily(id, "ko"); code == "" {
			t.Fatal("invalid profile accepted")
		}
	}
}

// TestNovelExplicitExecution は専用キー・命令とデータの分離・予算・応答照合を実 HTTP で確認する。
func TestNovelExplicitExecution(t *testing.T) {
	for _, tc := range []struct {
		name  string
		items []modelItem
		ok    bool
	}{
		{"valid", []modelItem{{"2", "moon"}, {"1", "cat"}}, true},
		{"duplicate", []modelItem{{"1", "cat"}, {"1", "moon"}}, false},
		{"missing", []modelItem{{"1", "cat"}}, false},
		{"unknown", []modelItem{{"3", "cat"}, {"2", "moon"}}, false},
		{"empty", []modelItem{{"1", " "}, {"2", "moon"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// AI の明示実行形式のみ許可し、利用者情報と旧 Bearer を転送しない。
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					Instructions string
					Messages     []struct{ Content string }
					Remaining    int `json:"remainingMilliseconds"`
					Calls        int `json:"maxProviderCalls"`
					Strict       bool
				}
				if r.URL.Path != novelExecutionPath || r.Header.Get("X-API-KEY") != nativeModeloToken ||
					r.Header.Get("Authorization") != "" || json.NewDecoder(r.Body).Decode(&body) != nil ||
					!body.Strict || body.Calls != 1 || body.Remaining < 1 || body.Remaining > 5000 ||
					!strings.Contains(body.Instructions, "English") || strings.Contains(body.Instructions, "猫") ||
					len(body.Messages) != 1 || !strings.Contains(body.Messages[0].Content, "cat") {
					t.Error("invalid explicit execution contract")
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"providerCalls": 1, "output": map[string]any{"items": tc.items}})
			}))
			defer server.Close()

			// 入力の順が違っても許可し、対応しない ID は一件でもあれば拒否する。
			provider, err := nativeProvider(server.URL, nativeModeloToken)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			input := nativeTranslationInput{Target: "en", Terms: map[string]string{"猫": "cat"},
				Items: []nativeSegment{{ID: "1", Plain: "猫"}, {ID: "2", Plain: "月"}}}
			result, err := (explicitTranslator{provider}).translate(ctx, input)
			if (err == nil) != tc.ok || tc.ok && result["1"] != "cat" {
				t.Fatalf("alignment: %v %v", result, err)
			}
		})
	}
}

// verifyTranslationBatches は起動済みの隔離 DB で途中の保存量、取消、再試行、確定を順に確認する。
func verifyTranslationBatches(t *testing.T, ctx context.Context, db *sql.DB, ep episode, source nativeSource) {
	t.Helper()
	n := nativeNovel{db: db, model: "batch-test", fingerprint: hash("batches"),
		translations: mysqltranslation.New(db, requireNovelActor)}
	const actor = 73531
	glossary := Glossary{Version: "empty-v1"}
	input := nativeTranslationCommand{Revision: source.Revision, IdempotencyKey: "batch-first"}
	job, queued, err := n.reserveJob(ctx, ep, source, actor, "ko", glossary, input)
	if err != nil || !queued {
		t.Fatalf("batch setup: %v", err)
	}
	// 本番と同じ保存ポートに差分または統合済みの行を渡す。
	save := func(ctx context.Context, step nativeJob, state string, results, failures map[string]string) bool {
		step.Results, step.Errors = results, failures
		return n.translations.FinishStep(ctx, step, state)
	}
	start := func() {
		t.Helper()
		if _, err := db.ExecContext(ctx, "UPDATE novel_go_translation SET state='RUNNING' WHERE cache_key=?", job.Key); err != nil {
			t.Fatal(err)
		}
	}
	start()

	// 二つの差分を書き、途中では親が空のままであることを確認する。
	empty := map[string]string{}
	first, second := source.Segments[0].ID, source.Segments[1].ID
	if !save(ctx, *job, "RUNNING", map[string]string{first: "猫"}, empty) ||
		!save(ctx, *job, "RUNNING", empty, map[string]string{second: "TRANSLATION_FAILED"}) {
		t.Fatal("batch save failed")
	}
	var count int
	var parent string
	if err = db.QueryRowContext(ctx, `SELECT results_json,(SELECT COUNT(*) FROM novel_go_translation_batch b
		WHERE b.cache_key=t.cache_key) FROM novel_go_translation t WHERE cache_key=?`, job.Key).Scan(&parent, &count); err != nil ||
		count != 2 || parent != "{}" {
		t.Fatalf("unexpected cumulative writes: %d %s %v", count, parent, err)
	}

	// 取消後の書き込みと再予約前の fence を拒否する。新しい処理には途中経過が残る。
	old := *job
	if _, err = n.cancelTranslation(ctx, ep, actor, job.ID); err != nil || save(ctx, old, "FAILED", empty, empty) {
		t.Fatalf("cancel: %v", err)
	}
	input.IdempotencyKey, input.RetryFailed = "batch-second", true
	job, queued, err = n.reserveJob(ctx, ep, source, actor, "ko", glossary, input)
	if err != nil || !queued || job.Results[first] != "猫" || job.Errors[second] == "" {
		t.Fatalf("partial results lost: %v", err)
	}
	start()
	stale := *job
	stale.Revision = hash("older")
	if save(ctx, old, "RUNNING", empty, empty) || save(ctx, stale, "RUNNING", empty, empty) {
		t.Fatal("old worker persisted")
	}

	// 修復の成功分だけエラーが消え、全体を確定した取引で差分が消える。
	if !save(ctx, *job, "RUNNING", map[string]string{second: "月"}, empty) {
		t.Fatal("repair failed")
	}
	repaired, err := n.ownedJob(ctx, ep, actor, job.ID)
	if err != nil || len(repaired.Errors) != 0 || len(repaired.Results) != 2 ||
		!save(ctx, *job, "SUCCEEDED", repaired.Results, repaired.Errors) {
		t.Fatalf("repair results: %v", err)
	}
	if err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM novel_go_translation_batch WHERE cache_key=?", job.Key).Scan(&count); err != nil || count != 0 {
		t.Fatalf("batches retained: %v", err)
	}
}
