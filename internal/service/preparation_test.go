package service

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

type fixtureStore struct {
	mutex       sync.Mutex
	current     plan
	uploads     []string
	unavailable bool
}

// plan は隔離されたテスト状態からコピーを返し、管理者確認を再現する。
func (f *fixtureStore) plan(ctx context.Context, auth http.Header, _ episode, _ string) (plan, error) {
	if auth.Get("Authorization") != "Bearer synthetic-admin" {
		return plan{}, &failure{403, "NOVEL_ADMIN_REQUIRED", false}
	}
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.unavailable {
		return plan{}, &failure{503, "NOVEL_AUDIO_STORE_UNAVAILABLE", true}
	}
	copyOfPlan := f.current
	copyOfPlan.Parts = append([]part(nil), f.current.Parts...)
	return copyOfPlan, nil
}

// upload は準備した資産だけを READY に移し、保存回数を記録する。
func (f *fixtureStore) upload(_ context.Context, _ http.Header, _ episode, revision, _ string, value part, _ []byte) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if revision != f.current.Revision {
		return &failure{409, "SOURCE_REVISION_CONFLICT", false}
	}
	for i := range f.current.Parts {
		if f.current.Parts[i].Identity == value.Identity {
			f.current.Parts[i].Ready = true
		}
	}
	f.uploads = append(f.uploads, value.Segment)
	return nil
}

type fixtureSpeech struct {
	mutex   sync.Mutex
	called  []string
	started chan struct{}
	unblock chan struct{}
	fail    bool
}

// opus は共有処理の同時要求を観測する合成スタブ。
func (f *fixtureSpeech) opus(ctx context.Context, input synthesisRequest) (opusSynthesis, error) {
	f.mutex.Lock()
	f.called = append(f.called, input.text)
	broken := f.fail
	f.mutex.Unlock()
	if f.started != nil {
		f.started <- struct{}{}
		select {
		case <-ctx.Done():
			return opusSynthesis{}, ctx.Err()
		case <-f.unblock:
		}
	}
	if broken {
		return opusSynthesis{}, &failure{503, "NOVEL_SHARED_TTS_UNAVAILABLE", true}
	}
	return opusSynthesis{data: []byte("isolated fixture audio")}, nil
}

var fixtureEpisode = episode{"kakuyomu", "900719925474099300100", "900719925474099300101"}

const fixtureVoice = "qwen-prepared-01"

// TestReadAheadWaitDoesNotRetainPredecessor は先行要求の存続と再実行が待機要求に依存しないことを確認する。
func TestReadAheadWaitDoesNotRetainPredecessor(t *testing.T) {
	work := &flight{done: make(chan struct{})}
	p := &preparation{pending: map[string]*flight{"previous": work}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if found, err := p.awaitExisting(ctx, "previous"); !found || err != context.Canceled {
		t.Fatalf("expected the read-ahead wait to cancel, found=%v err=%v", found, err)
	}
	if work.waiters != 0 {
		t.Fatalf("read-ahead must not keep the preceding synthesis alive, waiters=%d", work.waiters)
	}

	close(work.done)
	if found, err := p.awaitExisting(t.Context(), "previous"); !found || err != nil {
		t.Fatalf("expected the completed predecessor, found=%v err=%v", found, err)
	}
	if found, err := p.awaitExisting(t.Context(), "absent"); found || err != nil || len(p.pending) != 1 {
		t.Fatalf("read-ahead must not start a missing predecessor, found=%v err=%v", found, err)
	}
}

// prepFixture は Java の原文順と同じ順序の準備済みハッシュを持つテスト計画を返す。
func prepFixture(ready bool) *fixtureStore {
	texts := []string{"猫の声。", "二文目。", "三文目。", "四文目。"}
	store := &fixtureStore{current: plan{Revision: "rev1"}}
	for i, spoken := range texts {
		digest := hash(spoken)
		key := "kakuyomu:900719925474099300100:900719925474099300101|shared-audio|ja|0|" +
			digest + "|qwen-prepared-01-v1|qwen3-tts-0.6b-base-int4|opus-24k-v1"
		store.current.Parts = append(store.current.Parts, part{
			Segment: string(rune('a' + i)), Text: spoken, TextHash: digest, Identity: hash(key), Ready: ready,
		})
	}
	return store
}

// fixtureAuth は実データを含まない管理者セッションを返す。
func fixtureAuth() http.Header { return http.Header{"Authorization": {"Bearer synthetic-admin"}} }

// TestPreparationFirstBufferAndWarmCache は先頭・シーク位置・先読みを順に準備し、再要求が合成しないことを検証する。
func TestPreparationFirstBufferAndWarmCache(t *testing.T) {
	store := prepFixture(false)
	speech := &fixtureSpeech{}
	ctx := context.Background()
	app := newPreparation(ctx, store, speech)

	// 最初の応答に先読みを含めず、各ウィンドウを明示的に送る。
	first := preparationRequest{Revision: "rev1", Voice: fixtureVoice}
	got, err := app.prepare(ctx, fixtureAuth(), fixtureEpisode, first)
	if err != nil || len(got.Parts) != 1 || got.Parts[0].Segment != "a" || got.Parts[0].Disposition != "generated" || got.Published {
		t.Fatalf("cold first part: %+v, %v", got, err)
	}
	ahead := preparationRequest{Revision: "rev1", Voice: fixtureVoice, Segment: "c", LookAhead: 2}
	got, err = app.prepare(ctx, fixtureAuth(), fixtureEpisode, ahead)
	if err != nil || len(got.Parts) != 2 || got.Parts[0].Segment != "c" || got.Parts[1].Segment != "d" {
		t.Fatalf("seek window: %+v, %v", got, err)
	}
	buffer := preparationRequest{Revision: "rev1", Voice: fixtureVoice, Segment: "b", LookAhead: 2}
	got, err = app.prepare(ctx, fixtureAuth(), fixtureEpisode, buffer)
	if err != nil || len(got.Parts) != 3 || got.Parts[0].Disposition != "generated" ||
		got.Parts[1].Disposition != "ready" || got.Parts[2].Disposition != "ready" {
		t.Fatalf("mixed buffer window: %+v, %v", got, err)
	}

	// アプリ再生成後は共有ストアの READY を利用する。
	restarted := newPreparation(ctx, store, speech)
	got, err = restarted.prepare(ctx, fixtureAuth(), fixtureEpisode, first)
	if err != nil || len(got.Parts) != 1 || got.Parts[0].Disposition != "ready" ||
		!reflect.DeepEqual(store.uploads, []string{"a", "c", "d", "b"}) || len(speech.called) != 4 {
		t.Fatalf("warm replay: %+v, %v, uploads=%v; synthesis=%v", got, err, store.uploads, speech.called)
	}
}

// TestConcurrentPreparationKeepsWorkAfterDisconnect は再生セッションの切断と重複要求を再現する。
func TestConcurrentPreparationKeepsWorkAfterDisconnect(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	store := prepFixture(false)
	speech := &fixtureSpeech{started: make(chan struct{}, 4), unblock: make(chan struct{})}
	app := newPreparation(ctx, store, speech)
	firstCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	in := preparationRequest{Revision: "rev1", Voice: fixtureVoice}

	first := make(chan error, 1)
	go func() {
		_, err := app.prepare(firstCtx, fixtureAuth(), fixtureEpisode, in)
		first <- err
	}()
	select {
	case <-speech.started:
	case <-ctx.Done():
		t.Fatal("cold synthesis never started")
	}
	const players = 10
	joined := make(chan error, players)
	for i := 0; i < players; i++ {
		go func() {
			_, err := app.prepare(ctx, fixtureAuth(), fixtureEpisode, in)
			joined <- err
		}()
	}
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("disconnect: %v", err)
	}
	close(speech.unblock)
	for i := 0; i < players; i++ {
		if err := <-joined; err != nil {
			t.Fatal(err)
		}
	}
	if len(speech.called) != 1 || len(store.uploads) != 1 {
		t.Fatalf("synthesis=%v, uploads=%v", speech.called, store.uploads)
	}
}

// TestPreparationDenialAndRecovery は古いリビジョン、権限、壊れたハッシュ、依存停止からの再試行を確認する。
func TestPreparationDenialAndRecovery(t *testing.T) {
	ctx := context.Background()
	store := prepFixture(false)
	speech := &fixtureSpeech{}
	app := newPreparation(ctx, store, speech)
	in := preparationRequest{Revision: "rev1", Voice: fixtureVoice}
	check := func(headers http.Header, req preparationRequest, status int) {
		t.Helper()
		_, err := app.prepare(ctx, headers, fixtureEpisode, req)
		var result *failure
		if !errors.As(err, &result) || result.status != status {
			t.Fatalf("want %d, got %v", status, err)
		}
	}

	// 認可とハッシュの照合が完了するまでは外部モデルを呼ばない。
	check(nil, in, 403)
	stale := in
	stale.Revision = "old"
	check(fixtureAuth(), stale, 409)
	original := store.current.Parts[0].Identity
	store.current.Parts[0].Identity = strings.Repeat("0", 64)
	check(fixtureAuth(), in, 502)
	store.current.Parts[0].Identity = original
	store.unavailable = true
	check(fixtureAuth(), in, 503)
	store.unavailable = false
	if len(speech.called) != 0 {
		t.Fatal("denied request started synthesis")
	}

	// 失敗は READY を作らず、次の明示要求で回復できる。
	speech.fail = true
	check(fixtureAuth(), in, 503)
	speech.fail = false
	got, err := app.prepare(ctx, fixtureAuth(), fixtureEpisode, in)
	if len(speech.called) != 2 || len(store.uploads) != 1 || err != nil || len(got.Parts) != 1 {
		t.Fatalf("recover: result=%+v err=%v", got, err)
	}
}

// TestGinSpringCompatibility はルビ、文字列の回 ID、セッション、上流ステータスをそのまま中継する。
func TestGinSpringCompatibility(t *testing.T) {
	const source = `{"body":{"rawJa":"<ruby>猫<rt>ねこ</rt></ruby>","episodeId":"900719925474099300101","glossaryVersion":"g1","translatedText":"고양이"}}`
	ctx := context.Background()
	spring := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer synthetic-admin" || r.Header.Get("Cookie") != "session=isolated" {
			w.WriteHeader(403)
			return
		}
		if r.URL.Query().Get("targetLanguage") != "ko" {
			w.WriteHeader(400)
			return
		}
		w.Header().Set("Set-Cookie", "renewed=test; Path=/; HttpOnly")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(source))
	}))
	defer spring.Close()
	app, err := New(ctx, Config{BEURL: spring.URL, InternalURL: spring.URL})
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/kakuyomu/900719925474099300100/episodes/900719925474099300101/reader?targetLanguage=ko"
	req := httptest.NewRequest(http.MethodGet, path, nil)
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != 403 {
		t.Fatalf("unauthorized upstream: %d", rec.Code)
	}
	req.Header.Set("Authorization", "Bearer synthetic-admin")
	req.Header.Set("Cookie", "session=isolated")
	rec = httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != 200 || rec.Body.String() != source || rec.Header().Get("Set-Cookie") != "renewed=test; Path=/; HttpOnly" {
		t.Fatalf("compatibility response: %s %v", rec.Body, rec.Header())
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	spring.Close()
	rec = httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != 502 {
		t.Fatalf("unavailable upstream: %d", rec.Code)
	}
}

// BenchmarkWarmPreparationParallel は共有キャッシュ命中のサーバー処理と割り当てを測る。
func BenchmarkWarmPreparationParallel(b *testing.B) {
	app := newPreparation(context.Background(), prepFixture(true), &fixtureSpeech{})
	req := preparationRequest{Revision: "rev1", Voice: fixtureVoice, LookAhead: 2}
	headers := fixtureAuth()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := app.prepare(context.Background(), headers, fixtureEpisode, req); err != nil {
				b.Error(err)
			}
		}
	})
}
