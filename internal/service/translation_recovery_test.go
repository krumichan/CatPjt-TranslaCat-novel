package service

import (
	"context"
	"strconv"
	"testing"
	"time"
	"translacat/novel/internal/translation"
)

// recoveryStore は各保存の終了状態を検査するためのストア。
type recoveryStore struct {
	translation.Store
	last        nativeJob
	written     int
	checkpoints int
}

func (s *recoveryStore) Begin(context.Context, nativeJob) bool { return true }

// FinishStep は保存された状態を後続の明示的な再試行に渡す。
func (s *recoveryStore) FinishStep(_ context.Context, job nativeJob, state string) bool {
	// 途中では各区間を一度だけ数える。終了時の統合書き込みは含めない。
	if state == "RUNNING" {
		s.written += len(job.Results) + len(job.Errors)
		s.checkpoints++
	}
	s.last = job
	s.last.State = state
	return true
}

// recoveryProvider は一件だけ欠落した応答と上流障害を再現する。
type recoveryProvider struct {
	calls     [][]string
	failFirst bool
}

// translate は最初の要求でのみ欠落または上流障害を返し、再送した ID を記録する。
func (p *recoveryProvider) translate(_ context.Context, input nativeTranslationInput) (map[string]string, error) {
	texts := map[string]string{}
	var ids []string
	for _, item := range input.Items {
		ids = append(ids, item.ID)
		if len(p.calls) != 0 || item.ID != "b" {
			texts[item.ID] = "번역-" + item.ID
		}
	}
	p.calls = append(p.calls, ids)
	if p.failFirst && len(p.calls) == 1 {
		return nil, &failure{502, "TRANSLATION_UPSTREAM_FAILED", true}
	}
	return texts, nil
}

// TestFirstBatchGatewayFailure は先頭 27 文が失敗した回で後続 219 文の再課金を防ぐ。
func TestFirstBatchGatewayFailure(t *testing.T) {
	store, provider := &recoveryStore{}, &recoveryProvider{failFirst: true}
	n := &nativeNovel{ctx: context.Background(), slots: make(chan struct{}, 1), translations: store, translator: provider}
	job := nativeJob{Lease: time.Now().Add(time.Minute).UnixMilli(), Results: map[string]string{}, Errors: map[string]string{}}
	var source nativeSource
	for i := 0; i < 246; i++ {
		// 先頭のみ 27 文、以降は最大 28 文ずつの 9 要求を再現する。実際の本文や辞書は使わない。
		plain := "あいうえおかきくけこさしすせそたちつ"
		if i < 27 {
			plain += "てとな"
		}
		source.Segments = append(source.Segments, nativeSegment{ID: strconv.Itoa(i), Plain: plain})
	}

	n.translateJob(episode{}, source, job, Glossary{}, "")
	// 9 バッチの累積再保存を検出する。失敗した先頭 27 文も一回分に含む。
	if store.checkpoints != 9 || store.written != 246 {
		t.Fatalf("unexpected checkpoint volume: %d/%d", store.checkpoints, store.written)
	}
	if len(provider.calls) != 9 || len(store.last.Errors) != 27 || len(store.last.Results) != 219 || store.last.State != "FAILED" {
		t.Fatal("failed batch was retried automatically or affected another batch")
	}

	// 明示的な復旧では既に保存した後続文を含めず、失敗した範囲を小さくする。
	before := len(provider.calls)
	n.translateJob(episode{}, source, store.last, Glossary{}, "")
	seen := map[string]bool{}
	for _, ids := range provider.calls[before:] {
		if len(ids) >= 27 {
			t.Fatal("repeated the entire failed request")
		}
		for _, id := range ids {
			index, err := strconv.Atoi(id)
			if err != nil || index >= 27 || seen[id] {
				t.Fatal("replayed an already translated sentence")
			}
			seen[id] = true
		}
	}
	if len(seen) != 27 || store.last.State != "SUCCEEDED" || len(store.last.Results) != 246 {
		t.Fatal("did not commit the complete episode")
	}
}

// TestRecoverOnlyMissingSegment は欠落を含む応答の前後を保存し、再試行で成功済みの文を送らない。
func TestRecoverOnlyMissingSegment(t *testing.T) {
	store, provider := &recoveryStore{}, &recoveryProvider{}
	n := &nativeNovel{ctx: context.Background(), slots: make(chan struct{}, 1), translations: store, translator: provider}
	source := nativeSource{Segments: []nativeSegment{
		{ID: "a", Plain: "朝"}, {ID: "b", Plain: "昼"}, {ID: "c", Plain: "夜"},
	}}
	job := nativeJob{Lease: time.Now().Add(time.Minute).UnixMilli(), Results: map[string]string{}, Errors: map[string]string{}}

	// 最初の実行では、空白や欠落のある項目のみを失敗とする。
	n.translateJob(episode{}, source, job, Glossary{}, "")
	if store.last.State != "FAILED" || len(store.last.Results) != 2 || store.last.Errors["b"] == "" {
		t.Fatal("the missing translation invalidated its neighbours")
	}

	// 再試行の対象と、全件保存後の状態を別々に検証する。
	n.translateJob(episode{}, source, store.last, Glossary{}, "")
	if len(provider.calls) != 2 || len(provider.calls[1]) != 1 || provider.calls[1][0] != "b" {
		t.Fatal("already saved sentences were sent again")
	}
	if store.last.State != "SUCCEEDED" || len(store.last.Results) != 3 || len(store.last.Errors) != 0 {
		t.Fatal("episode is incomplete after recovery")
	}
}

// TestExpiredTailIsRecoverable は中断した仕事の未生成文と空行を区別する。
func TestExpiredTailIsRecoverable(t *testing.T) {
	source := nativeSource{Segments: []nativeSegment{{ID: "first", Plain: "朝"}, {ID: "space", Plain: "　"}, {ID: "tail", Plain: "夜"}}}
	job := nativeJob{State: "FAILED", Results: map[string]string{"first": "아침"}}

	out := nativeSnapshot(episode{}, source, &job, "g", "ko")
	items := out["segments"].([]map[string]any)

	if items[0]["status"] != "SUCCEEDED" || items[1]["status"] != "SUCCEEDED" ||
		items[2]["status"] != "FAILED" || out["durableComplete"] != false {
		t.Fatal("unfinished tail cannot be recovered")
	}
}

// TestBatchIdentityAndGateway は未知の ID と上流失敗の双方で他の文の訳を保存しない。
func TestBatchIdentityAndGateway(t *testing.T) {
	job := nativeJob{Results: map[string]string{"old": "저장됨"}, Errors: map[string]string{}}
	batch := []nativeSegment{{ID: "a"}, {ID: "b"}}
	texts := map[string]string{"a": "아침", "other": "다른 문장"}

	recordTranslations(&job, batch, texts, nil)
	if len(job.Results) != 1 || len(job.Errors) != 2 {
		t.Fatal("unknown ID accepted")
	}

	delete(texts, "other")
	recordTranslations(&job, batch, texts, &failure{502, "TRANSLATION_UPSTREAM_FAILED", true})
	if len(job.Results) != 1 || job.Errors["a"] != "TRANSLATION_UPSTREAM_FAILED" || job.Results["old"] != "저장됨" {
		t.Fatal("transport failure altered stored translations")
	}
}
