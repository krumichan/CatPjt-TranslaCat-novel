package service

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"translacat/novel/internal/narration"
)

type nativeBaseline struct {
	Platform   string            `json:"platform"`
	Work       string            `json:"work"`
	Episode    string            `json:"episode"`
	Model      string            `json:"model"`
	Genres     json.RawMessage   `json:"genres"`
	Ranking    json.RawMessage   `json:"ranking"`
	WorkResult json.RawMessage   `json:"workResult"`
	Source     nativeSource      `json:"source"`
	Errors     map[string]string `json:"errors"`
}

// readNativeBaseline は Spring から固定した公開の原文・モデル識別を読み込む。原文契約を満たさないデータは検証に使えないためテストを終了する。
func readNativeBaseline(t *testing.T) nativeBaseline {
	t.Helper()
	data, err := os.ReadFile("testdata/native-spring-reader.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture nativeBaseline
	if err = json.Unmarshal(data, &fixture); err != nil || !validNativeSource(&fixture.Source) {
		t.Fatalf("invalid compatibility fixture: %v", err)
	}
	return fixture
}

// TestNativeSpringIdentity は長い不透明 ID、ルビ、文字数、翻訳と音声のキャッシュキーが旧 Spring と一致することを検証する。
// 原文だけの reader が、未翻訳の状態と既存セグメントを返すことも確認する。
func TestNativeSpringIdentity(t *testing.T) {
	fixture := readNativeBaseline(t)
	ep, ok := parseEpisode(fixture.Platform + "/" + fixture.Work + "/" + fixture.Episode)
	if !ok {
		t.Fatal("opaque Kakuyomu episode ID rejected")
	}
	if !springSourceIdentity(ep, fixture.Source) {
		t.Fatal("Spring produced different source and segment IDs")
	}
	if storyLength(" \ufeff\t") != 0 || storyLength(" 猫 ") != 3 {
		t.Fatal("Spring space semantics changed")
	}

	// 原文の互換性が成立してから、利用者ごとのキーと共有キーを同じ材料で比較する。
	n := nativeNovel{model: fixture.Model, fingerprint: hash("novel-plan-v1|0|2|LEGACY|CURRENT|8192|fixture-model|legacy|none|8192|standard")}
	cache, shared := n.translationKeys(ep, fixture.Source, "ko", "empty-v1", 73)
	legacy := fixture.Platform + ":" + fixture.Work + ":" + fixture.Episode + "|" + fixture.Source.Revision +
		"|ja-boundaries-v1|ko|novel-ko-v1|segment-items-v2-compact|empty-v1|fixture-model|73|" + n.fingerprint
	if cache != hash(legacy) || shared != hash("shared-translation-v1|"+strings.Replace(legacy, "|73|", "|", 1)) {
		t.Fatal("Spring translation cache key changed")
	}

	// 同じ原文から旧オブジェクトキーが得られ、作業を開始していなくても reader が原文を返すか確認する。
	items := nativeParts(ep, fixture.Source, fixtureVoice)
	prior := "kakuyomu:900719925474099300100:900719925474099300101|shared-audio|ja|0|" +
		hash("猫が鳴いた。") + "|qwen-prepared-01-v1|qwen3-tts-0.6b-base-int4|opus-24k-v1"
	if len(items) != 2 || items[0].Identity != hash(prior) {
		t.Fatal("old R2 identity changed")
	}
	snapshot := nativeSnapshot(ep, fixture.Source, nil, "empty-v1", "ko")
	if snapshot["state"] != "SOURCE_READY" || snapshot["totalSegments"] != 2 {
		t.Fatalf("reader source-only snapshot: %v", snapshot)
	}
}

type nativeResponse struct {
	status int
	code   string
	body   json.RawMessage
}

const nativeFuenteToken = "synthetic-source-private-token"
const nativeModeloToken = "synthetic-model-private-token"
const nativeSpeechToken = "synthetic-tts-private-token"

// TestNativeNovelWithoutCore はビルド済み Go と実 MySQL、擬似依存を Core なしで起動する。
func TestNativeNovelWithoutCore(t *testing.T) {
	binary, dsn := os.Getenv("NOVEL_NATIVE_TEST_BIN"), os.Getenv("NOVEL_NATIVE_TEST_DSN")
	if binary == "" || dsn == "" {
		t.Skip("standalone native integration resources are not bound")
	}
	fixture := readNativeBaseline(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	conn, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal("isolated MySQL unavailable")
	}
	defer conn.Close()
	var schema string
	if err = conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema); err != nil || schema != "novel_go_native_test" {
		t.Fatal("invalid isolated schema")
	}
	migrateNativeFixture(t, ctx, conn)
	opus, err := os.ReadFile(os.Getenv("NOVEL_NATIVE_TEST_OPUS"))
	if err != nil {
		t.Fatal(err)
	}
	if length, valid := narration.OpusDuration(opus); !valid || length < 0.25 {
		t.Fatal("known Spring Opus fixture rejected")
	}

	// Source、model、TTS は別々の loopback ポートとサービス専用トークンを使う。
	var sourceCalls, modelCalls atomic.Int32
	var failNext atomic.Bool
	source := nativeFixtureSource(t, fixture, &sourceCalls)
	defer source.Close()
	releaseFailure := make(chan struct{}, 1)
	model := nativeFixtureModel(t, &modelCalls, &failNext, releaseFailure)
	defer model.Close()
	tts, calls := nativeFixtureTTS(t, opus)
	defer tts.Close()
	store := t.TempDir()
	origin, stop := launchNativeFixture(t, ctx, binary, dsn, store, source.URL, model.URL, tts.URL)
	defer stop()
	auth := syntheticJWT("ADMIN", time.Now().Add(time.Minute))
	member := syntheticJWT("USER", time.Now().Add(time.Minute))
	root := "/api/v1/" + fixture.Platform
	address := root + "/" + fixture.Work + "/episodes/" + fixture.Episode
	admin := "/api/v1/admin/novel/audio-preparation/" + fixture.Platform + "/" + fixture.Work + "/" + fixture.Episode
	client := &http.Client{Timeout: 15 * time.Second}
	call := func(method, path, token string, payload any) nativeResponse {
		t.Helper()
		return requestNative(t, ctx, client, origin, method, path, token, payload)
	}
	assert := func(response nativeResponse, status int, code string) {
		t.Helper()
		if response.status != status || response.code != code {
			t.Fatalf("expected %d %s, got %d %s %s", status, code, response.status, response.code, response.body)
		}
	}

	// ジャンル・作品・回、Ruby を実 HTTP と SQL の現在版から確認する。
	assert(call("GET", address+"/reader", "", nil), 401, fixture.Errors["unauthenticated"])
	assert(call("GET", address+"/reader", member, nil), 403, fixture.Errors["member"])
	for _, path := range []string{root + "/genres", root + "/ranking/novels/daily/1", root + "/novels/" + fixture.Work} {
		result := call("GET", path, auth, nil)
		assert(result, 200, "")
		if len(result.body) == 0 {
			t.Fatalf("empty catalog %s", path)
		}
	}
	reader := call("GET", address+"/reader", auth, nil)
	assert(reader, 200, "")
	if !strings.Contains(string(reader.body), "ねこ") || !strings.Contains(string(reader.body), fixture.Source.Revision) ||
		!strings.Contains(string(reader.body), "900719925474099300102") {
		t.Fatalf("reader source fixture: %s", reader.body)
	}
	// 同じ権限で一ページ分の原題と音声方針を取得し、新しい原文収集がないことを最後の件数で確認する。
	originPath := "/internal/v1/novel/wordbook/origins"
	sourceID := fixture.Platform + "/" + fixture.Work + "/" + fixture.Episode
	// Core と同じ鍵を使い、移行した公開列を既存の権限付き HTTP から検証する。
	verifyOriginImport(t, ctx, binary, dsn, conn, func(source string) nativeResponse {
		return call("POST", originPath, auth, []string{source})
	})
	assert(call("POST", originPath, member, []string{sourceID}), 403, fixture.Errors["member"])
	assert(call("POST", originPath, auth, make([]string, 31)), 400, "NOVEL_REQUEST_INVALID")
	origins := call("POST", originPath, auth, []string{sourceID, sourceID, "bad", "syosetu/n123aa/0"})
	assert(origins, 200, "")
	var titles map[string]originTitles
	if json.Unmarshal(origins.body, &titles) != nil || len(titles) != 2 ||
		titles[sourceID] != (originTitles{"猫の道", "猫と月"}) {
		t.Fatalf("unexpected origins: %s", origins.body)
	}
	voices := call("GET", "/internal/v1/novel/voices", auth, nil)
	assert(voices, 200, "")
	if !strings.Contains(string(voices.body), `"fish-audio-01":"qwen-prepared-01"`) {
		t.Fatalf("voice aliases: %s", voices.body)
	}

	// 以降の翻訳は従来の用語集とキャッシュの境界をそのまま使用する。
	term := map[string]any{"expectedVersion": "empty-v1", "terms": map[string]string{"猫": "고양이"}}
	glossary := call("POST", address+"/glossary", auth, term)
	assert(glossary, 200, "")
	assert(call("POST", address+"/glossary", auth, term), 409, fixture.Errors["staleGlossary"])

	// 翻訳を開始し、実 DB に確定した同じ仕事を再要求してもモデルを増やさない。
	command := map[string]any{"revision": fixture.Source.Revision, "idempotencyKey": "ko-start"}
	stale := map[string]any{"revision": strings.Repeat("a", 64), "idempotencyKey": "wrong-source"}
	assert(call("POST", address+"/translations", auth, stale), 409, fixture.Errors["staleRevision"])
	started := call("POST", address+"/translations", auth, command)
	assert(started, 200, "")
	koID := nativeJobSnapshot(t, started.body).ID
	another := syntheticActorJWT("ADMIN", "42", time.Now().Add(time.Minute))
	assert(call("GET", address+"/translations/"+koID, another, nil), 404, "JOB_NOT_FOUND")
	pollNative(t, ctx, func() nativeResponse { return call("GET", address+"/translations/"+koID, auth, nil) }, "SUCCEEDED")
	if modelCalls.Load() != 1 {
		t.Fatalf("Korean model calls: %d", modelCalls.Load())
	}
	retried := call("POST", address+"/translations", auth, command)
	if nativeJobSnapshot(t, retried.body).ID != koID || modelCalls.Load() != 1 {
		t.Fatal("translation cache missed")
	}
	if x := call("GET", address+"/reader", auth, nil); !strings.Contains(string(x.body), "고양이가 울었다") {
		t.Fatalf("cached translation unavailable: %s", x.body)
	}
	failNext.Store(true)
	en := map[string]any{"revision": fixture.Source.Revision, "idempotencyKey": "en-start", "targetLanguage": "en"}
	failed := call("POST", address+"/translations", auth, en)
	assert(failed, 200, "")
	enID := nativeJobSnapshot(t, failed.body).ID

	// 未完了の間は進行中を通知し、失敗確定後に同じ要求キーで復旧を開始できる。
	repair := map[string]any{"revision": fixture.Source.Revision, "idempotencyKey": "en-repair"}
	inProgress := call("POST", address+"/translations/"+enID+"/repair", auth, repair)
	releaseFailure <- struct{}{}
	assert(inProgress, 409, "TRANSLATION_IN_PROGRESS")
	pollNative(t, ctx, func() nativeResponse { return call("GET", address+"/translations/"+enID, auth, nil) }, "FAILED")
	assert(call("POST", address+"/translations/"+enID+"/repair", auth, repair), 200, "")
	pollNative(t, ctx, func() nativeResponse { return call("GET", address+"/translations/"+enID, auth, nil) }, "SUCCEEDED")
	if modelCalls.Load() != 3 || sourceCalls.Load() != 4 {
		t.Fatalf("source=%d model=%d", sourceCalls.Load(), modelCalls.Load())
	}

	// 未準備の先頭を再生する前に、壊れた Opus が永続資産として確定されないことを確認する。
	firstID := fixture.Source.Segments[0].ID
	data := map[string]any{"revision": fixture.Source.Revision, "segmentId": firstID,
		"language": "ja", "partIndex": 0, "voice": fixtureVoice, "bufferMs": 450}
	key := "/internal/v1/novel-audio/prepare/" + fixture.Platform + "/" + fixture.Work + "/" + fixture.Episode
	prepare := map[string]any{"revision": fixture.Source.Revision, "voice": fixtureVoice, "lookAhead": 1, "bufferMs": 450}
	assert(call("PUT", admin, auth, map[string]any{"revision": fixture.Source.Revision, "voice": fixtureVoice, "segmentId": firstID,
		"partIndex": 0, "textSha256": hash("猫が鳴いた。"), "audioBase64": "ZGF0YQ==", "contentType": "audio/ogg"}), 422, fixture.Errors["corruptOpus"])

	// 現行のオンデマンド再生は最初の区間を生成し、先読みは保存済みの区間を再合成せずに後続を準備する。
	played := call("POST", address+"/audio", auth, data)
	assert(played, 200, "")
	var audio struct {
		Audio       []byte `json:"audioBase64"`
		Format      string `json:"contentType"`
		Disposition string `json:"cacheDisposition"`
		Fresh       bool   `json:"freshSynthesis"`
	}
	if json.Unmarshal(played.body, &audio) != nil || audio.Format != "audio/ogg" ||
		audio.Disposition != "GENERATED" || !audio.Fresh || !bytes.Equal(audio.Audio, opus) || calls.Load() != 1 {
		t.Fatal("cold playback did not generate the first part once")
	}

	// 先頭の保存を確認してから後続を合成し、既存キャッシュの再準備では追加合成しない。
	ahead := map[string]any{"revision": fixture.Source.Revision, "segmentId": fixture.Source.Segments[1].ID,
		"language": "ja", "partIndex": 0, "voice": fixtureVoice, "bufferMs": 450, "afterSegmentId": firstID}
	next := call("POST", address+"/audio", auth, ahead)
	assert(next, 200, "")
	if !strings.Contains(string(next.body), "\"predecessorWaitMs\"") || calls.Load() != 2 {
		t.Fatal("read-ahead did not confirm the predecessor before generating the next part")
	}
	assert(call("POST", key, auth, prepare), 200, "")
	assert(call("PUT", admin+"/publication?revision="+fixture.Source.Revision+"&voice="+fixtureVoice, auth, nil), 200, "")
	warm := call("POST", address+"/audio", auth, data)
	assert(warm, 200, "")
	audio.Fresh = false
	if json.Unmarshal(warm.body, &audio) != nil || audio.Disposition != "shared-hit" ||
		audio.Fresh || !bytes.Equal(audio.Audio, opus) {
		t.Fatal("published playback missed the shared cache")
	}

	// 旧 Spring のオブジェクトキーとバイト列を保持し、再準備で新しい合成を増やさない。
	ep, _ := parseEpisode(fixture.Platform + "/" + fixture.Work + "/" + fixture.Episode)
	part := nativeParts(ep, fixture.Source, fixtureVoice)[0]
	object := "novel/audio/v1/" + part.Identity + "/1.ogg"
	content, err := os.ReadFile(filepath.Join(store, filepath.FromSlash(object)))
	if err != nil || !bytes.Equal(content, opus) {
		t.Fatal("shared R2 key or bytes changed")
	}
	assert(call("POST", key, auth, prepare), 200, "")
	if calls.Load() != 2 {
		t.Fatalf("warm playback made provider calls: %d", calls.Load())
	}

	// オブジェクト消失からの再試行は新しい attempt に同一 identity を保存する。
	if err = os.Remove(filepath.Join(store, filepath.FromSlash(object))); err != nil {
		t.Fatal(err)
	}
	assert(call("POST", address+"/audio", auth, data), 200, "")
	recovered := "novel/audio/v1/" + part.Identity + "/2.ogg"
	if _, err = os.Stat(filepath.Join(store, filepath.FromSlash(recovered))); err != nil || calls.Load() != 2 {
		t.Fatalf("object recovery providerCalls=%d err=%v", calls.Load(), err)
	}
	// 新しい Go プロセスでも DB とオブジェクトから再生を回復する。
	stop()
	origin, restart := launchNativeFixture(t, ctx, binary, dsn, store, source.URL, model.URL, tts.URL)
	defer restart()
	assert(call("POST", address+"/audio", auth, data), 200, "")
	assert(call("GET", address+"/translations/"+koID, auth, nil), 200, "")
	if sourceCalls.Load() != 4 || modelCalls.Load() != 3 || calls.Load() != 2 {
		t.Fatal("restart missed persistent caches")
	}
	// 同じ DB を使い、AI・TTS・単語帳のないプロセスでも認可と保存済みの結果を維持する。
	restart()
	offline := []string{"NOVEL_NATIVE_TRANSLATION_TOKEN=", "NOVEL_SHARED_TTS_TOKEN=", "NOVEL_FFMPEG_PATH="}
	origin, detach := launchNativeFixture(t, ctx, binary, dsn, store, source.URL, "", "", offline...)
	defer detach()
	assert(call("GET", address+"/reader", "", nil), 401, fixture.Errors["unauthenticated"])
	assert(call("GET", address+"/reader", member, nil), 403, fixture.Errors["member"])
	assert(call("GET", address+"/translations/"+koID, another, nil), 404, "JOB_NOT_FOUND")
	assert(call("GET", address+"/glossary", auth, nil), 200, "")
	assert(call("POST", originPath, auth, []string{sourceID}), 200, "")
	assert(call("POST", address+"/audio", auth, data), 200, "")
	cached := call("GET", address+"/reader", auth, nil)
	assert(cached, 200, "")
	if !strings.Contains(string(cached.body), "고양이가 울었다") || !strings.Contains(string(cached.body), "ねこ") {
		t.Fatal("detached reader lost legacy cache or ruby")
	}

	// 翻訳の拒否で予約を残さず、原文カタログと取消は処理する。
	pending := map[string]any{"revision": fixture.Source.Revision, "idempotencyKey": "offline-start"}
	assert(call("POST", address+"/translations", auth, pending), 503, "NOVEL_DEPENDENCY_UNAVAILABLE")
	assert(call("POST", address+"/translations/"+koID+"/repair", auth, pending), 503, "NOVEL_DEPENDENCY_UNAVAILABLE")
	var reserved int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM novel_go_idempotency WHERE request_key='offline-start'").Scan(&reserved); err != nil || reserved != 0 {
		t.Fatalf("unexpected offline reservation: %d err=%v", reserved, err)
	}
	catalog := root + "/novels/catalog"
	page := map[string]string{"kind": "RANKING", "period": "daily", "genreId": "1", "language": "ko", "idempotencyKey": "offline-page"}
	assert(call("POST", catalog, auth, page), 503, "NOVEL_DEPENDENCY_UNAVAILABLE")
	if sourceCalls.Load() != 4 {
		t.Fatal("disabled translation contacted the source")
	}
	page["language"] = "ja"
	raw := call("POST", catalog, auth, page)
	assert(raw, 200, "")
	snapshot := catalog + "/" + ownedSnapshotField(t, raw.body, "snapshotId")
	retry := snapshot + "/items/" + fixture.Work + "/retry"
	assert(call("POST", retry, another, map[string]string{"idempotencyKey": "retry"}), 404, "CATALOG_NOT_FOUND")
	assert(call("POST", retry, auth, map[string]string{"idempotencyKey": "retry"}), 503, "NOVEL_DEPENDENCY_UNAVAILABLE")
	assert(call("POST", snapshot+"/cancel", auth, nil), 200, "")
	detach()

	// 明示実行へ切り替えても旧版を参照せず、拒否された同じ要求キーで新しい結果を確定する。
	executor := nativeFixtureExecute(t)
	defer executor.Close()
	mode := "NOVEL_NATIVE_TRANSLATION_MODE=execute"
	origin, active := launchNativeFixture(t, ctx, binary, dsn, store, source.URL, executor.URL, "", mode)
	defer active()
	if x := call("GET", address+"/reader", auth, nil); x.status != 200 || strings.Contains(string(x.body), "고양이가 울었다") {
		t.Fatal("legacy cache leaked into execute")
	}
	executed := call("POST", address+"/translations", auth, pending)
	assert(executed, 200, "")
	execID := nativeJobSnapshot(t, executed.body).ID
	pollNative(t, ctx, func() nativeResponse { return call("GET", address+"/translations/"+execID, auth, nil) }, "SUCCEEDED")
	active()

	// 版を保持すると明示実行の結果を復元し、版も外すと原文と所有者の履歴だけを返す。
	offline = append(offline, mode)
	origin, retained := launchNativeFixture(t, ctx, binary, dsn, store, source.URL, "", "", offline...)
	defer retained()
	if x := call("GET", address+"/reader", auth, nil); x.status != 200 || !strings.Contains(string(x.body), "실행 결과") {
		t.Fatal("detached reader lost execute cache")
	}
	retained()
	offline = append(offline, "NOVEL_NATIVE_TRANSLATION_MODEL=", "NOVEL_NATIVE_TRANSLATION_FINGERPRINT=")
	origin, plain := launchNativeFixture(t, ctx, binary, dsn, store, source.URL, "", "", offline...)
	defer plain()
	x := call("GET", address+"/reader", auth, nil)
	assert(x, 200, "")
	if !strings.Contains(string(x.body), fixture.Source.Revision) || strings.Contains(string(x.body), "실행 결과") ||
		strings.Contains(string(x.body), "고양이가 울었다") || modelCalls.Load() != 3 || calls.Load() != 2 {
		t.Fatal("source-only reader used a model or selected an unrelated translation")
	}
	assert(call("GET", address+"/translations/"+execID, auth, nil), 200, "")
	assert(call("POST", address+"/translations", auth, pending), 503, "NOVEL_DEPENDENCY_UNAVAILABLE")
	plain()

	verifyTranslationBatches(t, ctx, conn, ep, fixture.Source)
	t.Logf("source_mock_calls=%d translation_mock_calls=%d tts_mock_provider_calls=%d warm_additional_calls=0", sourceCalls.Load(), modelCalls.Load(), calls.Load())
}

// migrateNativeFixture は Job 専用の空のテスト DB に、基礎スキーマから追加機能の順に DDL を適用する。
// 指定した移行ファイルが欠落するか文の実行に失敗した場合はそこでテストを終了する。
func migrateNativeFixture(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	first := os.Getenv("NOVEL_NATIVE_TEST_DDL")
	for _, name := range []string{first, filepath.Join(filepath.Dir(first), "002_novel_owned_features.sql"),
		filepath.Join(filepath.Dir(first), "003_novel_batches_origins.sql")} {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		for _, statement := range strings.Split(string(data), ";") {
			if strings.TrimSpace(statement) == "" {
				continue
			}
			if _, err = db.ExecContext(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// requestNative は指定期限つきでローカルのテスト HTTP リクエストを送り、状態コード、公開コード、本文を返す。
// 応答のサイズと JSON 構造を確認する。異なる応答形式を区別できない場合はテストを終了する。
func requestNative(t *testing.T, ctx context.Context, client *http.Client, origin, method, path, token string, input any) nativeResponse {
	t.Helper()
	var raw []byte
	if input != nil {
		raw, _ = json.Marshal(input)
	}
	request, err := http.NewRequestWithContext(ctx, method, origin+path, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		request.Header.Set("Authorization", token)
	}
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}

	// 必要な認証と形式を設定してから送信し、応答の全体を無制限に読み込まない。
	res, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, err = readBounded(res.Body, 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		Body json.RawMessage `json:"body"`
		Code string          `json:"code"`
	}
	if json.Unmarshal(raw, &envelope) != nil {
		t.Fatalf("invalid response: %d %s", res.StatusCode, raw)
	}

	// envelope 内の業務エラーと、公開ルートが直接返すエラーの位置を区別する。
	if envelope.Body != nil {
		var problem struct {
			Code string `json:"code"`
		}
		if res.StatusCode >= 400 {
			_ = json.Unmarshal(envelope.Body, &problem)
		}
		return nativeResponse{res.StatusCode, problem.Code, envelope.Body}
	}
	return nativeResponse{res.StatusCode, envelope.Code, raw}
}

type fixtureJobSnapshot struct {
	ID    string `json:"jobId"`
	State string `json:"state"`
}

// nativeJobSnapshot は公開 JSON から ID を持つジョブを読み取る。応答を解釈できない場合はテストを失敗させる。
func nativeJobSnapshot(t *testing.T, data []byte) fixtureJobSnapshot {
	t.Helper()
	var job fixtureJobSnapshot
	if json.Unmarshal(data, &job) != nil || job.ID == "" {
		t.Fatalf("invalid job: %s", data)
	}
	return job
}

// pollNative は同じジョブを短い間隔で読み直し、HTTP 200 と要求した状態の両方を確認するまで待つ。
// 期限を超えた場合は直前の応答を失敗時の診断に使う。
func pollNative(t *testing.T, ctx context.Context, request func() nativeResponse, state string) {
	t.Helper()
	for {
		response := request()
		job := nativeJobSnapshot(t, response.body)
		if response.status == 200 && job.State == state {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("translation did not reach %s: %s", state, response.body)
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// launchNativeFixture は指定の隔離 DB・ストレージと合成アダプターを使ってビルド済みの Novel 実行ファイルを起動する。
// ヘルスチェックの成功後に URL と複数回呼べる停止関数を返す。ヘルスチェックに達しなければ子プロセスを止めて失敗する。
func launchNativeFixture(t *testing.T, ctx context.Context, binary, dsn, store, source, model, tts string, extra ...string) (string, func()) {
	t.Helper()
	address := os.Getenv("NOVEL_NATIVE_TEST_ADDRESS")
	origin := "http://" + address
	var logs bytes.Buffer
	cmd := exec.CommandContext(ctx, binary)
	cmd.Stdout = &logs
	cmd.Stderr = &logs

	// 起動前に旧 BE の経路を空にし、テスト用の原文・DB・音声の接続先をセットする。
	cmd.Env = append(os.Environ(),
		"GIN_MODE=release", "NOVEL_HTTP_ADDR="+address, "NOVEL_COMPAT_BE_URL=", "NOVEL_COMPAT_INTERNAL_URL=",
		"NOVEL_NATIVE_ENABLED=true", "NOVEL_DATABASE_DSN="+dsn,
		"NOVEL_INTERNAL_JWT_SECRET_BASE64="+base64.StdEncoding.EncodeToString(syntheticSecret),
		"NOVEL_NATIVE_SOURCE_URL="+source, "NOVEL_NATIVE_SOURCE_TOKEN="+nativeFuenteToken,
		"NOVEL_NATIVE_TRANSLATION_URL="+model, "NOVEL_NATIVE_TRANSLATION_TOKEN="+nativeModeloToken,
		"NOVEL_NATIVE_TRANSLATION_MODEL=fixture-model", "NOVEL_NATIVE_TRANSLATION_FINGERPRINT="+hash("novel-plan-v1|0|2|LEGACY|CURRENT|8192|fixture-model|legacy|none|8192|standard"),
		"NOVEL_NATIVE_OBJECT_DIR="+store, "NOVEL_SHARED_TTS_URL="+tts, "NOVEL_SHARED_TTS_TOKEN="+nativeSpeechToken,
		"NOVEL_FFMPEG_PATH="+binary)
	cmd.Env = append(cmd.Env, extra...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	stop := func() { once.Do(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }) }
	healthy := false
	defer func() {
		if !healthy {
			stop()
			t.Log(logs.String())
		}
	}()

	// テスト要求を始める前に対象プロセスのヘルスを確認し、起動失敗は defer で後始末する。
	client := http.Client{Timeout: time.Second}
	for attempt := 0; attempt < 90; attempt++ {
		r, err := client.Get(origin + "/healthz")
		if err == nil {
			r.Body.Close()
			if r.StatusCode == 204 {
				healthy = true
				rss, err := exec.Command("ps", "-p", strconv.Itoa(cmd.Process.Pid), "-o", "rss=").Output()
				if err == nil {
					t.Logf("native_startup_rss_kib=%s", strings.TrimSpace(string(rss)))
				}
				return origin, stop
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("standalone native process did not start")
	return "", func() {}
}

// nativeFixtureSource は固定した作業の原文・ランキング・作品情報を返すローカルアダプターを起動し、成功した照会の回数を増やす。
// 原文取得用の認証だけを許可し、利用者 Cookie を転送した要求は拒否する。呼び出し側でサーバーを閉じる。
func nativeFixtureSource(t *testing.T, f nativeBaseline, calls *atomic.Int32) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+nativeFuenteToken || r.Header.Get("Cookie") != "" {
			http.Error(w, "wrong source authority", 401)
			return
		}

		// 正しいアダプター資格を確認した要求だけを数え、固定データから該当経路を返す。
		calls.Add(1)
		switch r.URL.Path {
		case "/v1/novel-source/" + f.Platform + "/genres":
			_, _ = w.Write(f.Genres)
		case "/v1/novel-source/" + f.Platform + "/ranking/novels/daily/1":
			// 日本語の一覧予約には公開形式ではなく原文 DTO を返す。
			if r.URL.Query().Get("format") == "catalog-source-v1" {
				_, _ = io.WriteString(w, `{"cards":[{"identifier":"`+f.Work+`","title":"合成作品","author":"作者","synopsis":"概要","sourcePosition":0,"rank":1}],"pageInfo":{"current":1},"sourceFetchMs":3}`)
				return
			}
			_, _ = w.Write(f.Ranking)
		case "/v1/novel-source/" + f.Platform + "/novels/" + f.Work:
			_, _ = w.Write(f.WorkResult)
		case "/v1/novel-source/" + f.Platform + "/" + f.Work + "/episodes/" + f.Episode:
			raw := f.Source
			raw.Revision = ""
			raw.Segments = nil
			for _, segment := range f.Source.Segments {
				raw.Paragraphs = append(raw.Paragraphs, nativeParagraph{segment.Plain, segment.Ruby})
			}
			_ = json.NewEncoder(w).Encode(raw)
		default:
			http.NotFound(w, r)
		}
	}))
}

// TestNativeTranslationConfiguration は無効化、部分設定、専用資格の混用を接続前に区別する。
func TestNativeTranslationConfiguration(t *testing.T) {
	for _, mode := range []string{"", "legacy", "execute"} {
		cfg := NativeConfig{TranslationMode: mode, SourceToken: nativeFuenteToken}
		if p, version, err := nativeTranslationProvider(&cfg, "jwt"); err != nil || p != nil || version != "" {
			t.Fatalf("invalid disconnected configuration: %q", mode)
		}

		// キャッシュの片方だけを与えた場合と、接続情報が片方だけの場合はエラーにする。
		cfg.TranslationModel = "fixture-model"
		if _, _, err := nativeTranslationProvider(&cfg, "jwt"); err == nil {
			t.Fatal("accepted partial cache identity")
		}
		cfg.TranslationFingerprint = hash("fixture")
		cfg.TranslationURL = "http://127.0.0.1:1"
		if _, _, err := nativeTranslationProvider(&cfg, "jwt"); err == nil {
			t.Fatal("accepted missing token")
		}
		cfg.TranslationURL, cfg.TranslationToken = "", nativeModeloToken
		if _, _, err := nativeTranslationProvider(&cfg, "jwt"); err == nil {
			t.Fatal("accepted missing endpoint")
		}

		// 接続ありの設定は疎通に依存せず、明示実行だけは専用資格を必須とする。
		cfg.TranslationURL = "http://127.0.0.1:1"
		if p, _, err := nativeTranslationProvider(&cfg, "jwt"); err != nil || p == nil {
			t.Fatalf("valid configuration rejected: %q", mode)
		}
		if mode == "execute" {
			cfg.TranslationToken = cfg.SourceToken
			if _, _, err := nativeTranslationProvider(&cfg, "jwt"); err == nil {
				t.Fatal("shared execution credential")
			}
		}
	}
	if _, _, err := nativeTranslationProvider(&NativeConfig{TranslationMode: "unknown"}, "jwt"); err == nil {
		t.Fatal("accepted unknown mode")
	}
}

// nativeFixtureExecute は専用キーと明示実行の要求を検証し、旧翻訳と区別できる結果を返す。
func nativeFixtureExecute(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Task     string              `json:"taskName"`
			Messages []map[string]string `json:"messages"`
		}
		var output struct {
			Items []modelItem `json:"items"`
		}
		if r.Method != "POST" || r.URL.Path != "/internal/v1/model/execute" || r.Header.Get("X-API-KEY") != nativeModeloToken ||
			r.Header.Get("Authorization") != "" || json.NewDecoder(r.Body).Decode(&request) != nil ||
			request.Task != novelExecutionPolicy || len(request.Messages) != 1 ||
			json.Unmarshal([]byte(request.Messages[0]["content"]), &output) != nil || len(output.Items) != 2 {
			http.Error(w, "invalid execute input", 400)
			return
		}

		// 原文 ID を維持して返し、キャッシュが実行方針に対応することを確認できるようにする。
		for i := range output.Items {
			output.Items[i].Text = "실행 결과"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"output": output, "providerCalls": 1})
	}))
}

// nativeFixtureModel は指定の形式と認証を確認し、入力されたセグメント ID を保持した翻訳を返す合成アダプターを作る。
// 故障フラグが立っていれば次の有効な要求を 503 にしてフラグを消費する。
func nativeFixtureModel(t *testing.T, calls *atomic.Int32, fail *atomic.Bool, release <-chan struct{}) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in nativeTranslationInput
		if r.URL.Path != "/v1/novel-translation" || r.Header.Get("Authorization") != "Bearer "+nativeModeloToken ||
			json.NewDecoder(r.Body).Decode(&in) != nil || len(in.Items) != 2 {
			http.Error(w, "invalid model input", 400)
			return
		}

		// 無効な入力は故障フラグを消費しないよう、有効な入力を検証した後で故障を注入する。
		calls.Add(1)
		if fail.Swap(false) {
			// 処理時間に依存せず、先行する復旧要求の照会が終わるまで応答を保留する。
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			http.Error(w, "mock failure", 503)
			return
		}
		translations := []string{"고양이가 울었다.", "달이 빛난다."}
		if in.Target == "en" {
			translations = []string{"The cat meowed.", "The moon shines."}
		}
		out := []map[string]string{}
		for i, segment := range in.Items {
			out = append(out, map[string]string{"id": segment.ID, "text": translations[i]})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": out})
	}))
}

// nativeFixtureTTS は合成音を返すローカル TTS を起動し、初めて受理した冪等キーの件数を追跡する。
// 受付、状態と音声取得の経路を再現する。呼び出し側がサーバーの終了を管理する。
func nativeFixtureTTS(t *testing.T, opus []byte) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	jobs := map[string]bool{}
	var lock sync.Mutex
	var calls atomic.Int32
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+nativeSpeechToken {
			http.Error(w, "wrong TTS authority", 401)
			return
		}
		if r.Method == "POST" && r.URL.Path == ttsJobsPath {
			var payload ttsJobRequest
			if json.NewDecoder(r.Body).Decode(&payload) != nil || payload.Speed != 1 || payload.Mode != "playback" || payload.BufferMs != 450 {
				http.Error(w, "invalid TTS request", 400)
				return
			}

			// 同一キーの並行受付でも初回だけを TTS の新規作業として数える。
			id := hash(r.Header.Get("Idempotency-Key"))[:32]
			lock.Lock()
			exists := jobs[id]
			if !exists {
				calls.Add(1)
				jobs[id] = true
			}
			lock.Unlock()
			if exists {
				_ = json.NewEncoder(w).Encode(ttsJob{ID: id, State: "succeeded", Format: "opus"})
				return
			}
			w.WriteHeader(202)
			_ = json.NewEncoder(w).Encode(ttsJob{ID: id, State: "queued", Format: "opus"})
			return
		}
		tail := strings.TrimPrefix(r.URL.Path, ttsJobsPath+"/")
		id, action, _ := strings.Cut(tail, "/")
		lock.Lock()
		exists := jobs[id]
		lock.Unlock()
		if !exists {
			http.NotFound(w, r)
			return
		}
		if action == "audio" {
			w.Header().Set("Content-Type", "audio/ogg; codecs=opus")
			_, _ = io.Copy(w, bytes.NewReader(opus))
			return
		}
		cacheHit := false
		_ = json.NewEncoder(w).Encode(ttsJob{ID: id, State: "succeeded", Format: "opus", CacheHit: &cacheHit})
	})), &calls
}
