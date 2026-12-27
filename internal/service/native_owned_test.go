package service

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const ownedTestWAVToken = "fixture-personal-wav-token-only"
const ownedTestDeleteToken = "fixture-account-lifecycle-only"
const ownedTestRubyToken = "fixture-display-ruby-service"
const ownedTestS3Access = "novelfixtureaccess"
const ownedTestS3Secret = "synthetic-local-s3-secret-only"
const ownedTestS3Bucket = "novel-fixture"

// TestNovelHTMLContract は二つのサイトの合成 HTML から、旧 Spring が保持する原文・UTF-16 ルビ・回 ID と前後の境界を再現できるかを確認する。
// 要求と違う canonical URL は原文として受け付けないことも検証する。
func TestNovelHTMLContract(t *testing.T) {
	syos, kaku := ownedHTMLFixtures(t)

	// なろうの固定 DOM で公開本文と回の前後リンク、補助平面文字を含むルビの範囲を確かめる。
	ep, _ := parseEpisode("syosyetu/n8080zz/2")
	source, err := parseNovelHTML(ep, syos)
	if err != nil || len(source.Paragraphs) != 2 || source.Previous == nil || *source.Previous != "1" || source.Next == nil || *source.Next != "3" {
		t.Fatalf("Syosyetu current shaped HTML: %+v %v", source, err)
	}
	if got := source.Paragraphs[0]; got.Text != "𠮷猫が鳴いた。" || len(got.Ruby) != 1 || got.Ruby[0] != (nativeRuby{2, 3, "猫", "ねこ"}) {
		t.Fatalf("UTF-16 authored ruby: %+v", got)
	}
	if source.Paragraphs[1].Text != "<原文>\n次へ。" || !segmentNativeSource(ep, &source) {
		t.Fatal("escaped source, newline or immutable revision changed")
	}

	// カクヨムの長い ID を文字列として保ち、別 ID の canonical は拒否されるか確かめる。
	ep, _ = parseEpisode("kakuyomu/900719925474099300100/900719925474099300101")
	source, err = parseNovelHTML(ep, kaku)
	if err != nil || source.Previous != nil || source.Next == nil || *source.Next != "900719925474099300102" ||
		!segmentNativeSource(ep, &source) || !springSourceIdentity(ep, source) {
		t.Fatalf("Kakuyomu HTML did not preserve long opaque IDs: %+v %v", source, err)
	}
	wrong := bytes.Replace(kaku, []byte("900719925474099300101"), []byte("900719925474099300109"), 1)
	if _, err = parseNovelHTML(ep, wrong); err == nil {
		t.Fatal("mismatched canonical accepted")
	}
}

// ownedHTMLFixtures は二つのサイトの DOM を再現したローカルの固定入力を返す。ファイルが読めない場合はテストを失敗させる。
func ownedHTMLFixtures(t *testing.T) ([]byte, []byte) {
	t.Helper()
	syos, err := os.ReadFile("testdata/native-syosyetu-episode.html")
	if err != nil {
		t.Fatal(err)
	}
	kaku, err := os.ReadFile("testdata/native-kakuyomu-episode.html")
	if err != nil {
		t.Fatal(err)
	}
	return syos, kaku
}

// ownedTestWAV はローカル応答用の短い 24kHz モノラル PCM16 の RIFF ファイルを生成する。外部音声合成には接続しない。
func ownedTestWAV() []byte {
	const frames = 2400
	data := make([]byte, 44+2*frames)
	copy(data, "RIFF")
	binary.LittleEndian.PutUint32(data[4:], uint32(len(data)-8))
	copy(data[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(data[16:], 16)
	binary.LittleEndian.PutUint16(data[20:], 1)
	binary.LittleEndian.PutUint16(data[22:], 1)
	binary.LittleEndian.PutUint32(data[24:], 24000)
	binary.LittleEndian.PutUint32(data[28:], 48000)
	binary.LittleEndian.PutUint16(data[32:], 2)
	binary.LittleEndian.PutUint16(data[34:], 16)

	// PCM 設定の後に実データ長を記録し、ヘッダーと一致する無音のフレームを使う。
	copy(data[36:], "data")
	binary.LittleEndian.PutUint32(data[40:], frames*2)
	return data
}

// TestNovelOwnedFeaturesWithoutCore は MySQL と署名を検証するローカル S3 を通じて業務所有を検証する。
func TestNovelOwnedFeaturesWithoutCore(t *testing.T) {
	bin, dsn, s3 := os.Getenv("NOVEL_NATIVE_TEST_BIN"), os.Getenv("NOVEL_NATIVE_TEST_DSN"), os.Getenv("NOVEL_NATIVE_TEST_S3")
	if bin == "" || dsn == "" || s3 == "" {
		t.Skip("isolated Mac MySQL and S3 were not supplied")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
	defer cancel()
	started := time.Now()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var schema string
	if err = db.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema); err != nil || schema != "novel_go_native_test" {
		t.Fatal("expected disposable schema")
	}
	migrateNativeFixture(t, ctx, db)
	store, err := newNovelS3(NovelS3Config{Endpoint: s3, Bucket: ownedTestS3Bucket, Region: "us-east-1", AccessKey: ownedTestS3Access, SecretKey: ownedTestS3Secret})
	if err != nil || store.origin.Hostname() != "127.0.0.1" {
		t.Fatalf("isolated S3 configuration: %v", err)
	}
	ownedBucket(t, ctx, store)
	syos, kaku := ownedHTMLFixtures(t)
	wav := ownedTestWAV()
	var plans, modelCalls, wavCalls atomic.Int32
	var failNext atomic.Bool
	dependency := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		switch {
		case path == "/n8080zz/2/", strings.HasPrefix(path, "/works/"):
			if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
				http.Error(w, "HTML credential leak", http.StatusBadRequest)
				return
			}
			if path == "/n8080zz/2/" {
				_, _ = w.Write(syos)
			} else {
				_, _ = w.Write(kaku)
			}
		case strings.HasPrefix(path, "/v1/novel-wav/"):
			serveOwnedWAV(w, r, wav, &wavCalls)
		case path == "/v1/novel-ruby" && r.Header.Get("Authorization") == "Bearer "+ownedTestRubyToken:
			serveOwnedRuby(w, r)
		case path == "/v1/novel-translation" && r.Header.Get("Authorization") == "Bearer "+nativeModeloToken:
			modelCalls.Add(1)
			if failNext.Swap(false) {
				http.Error(w, "synthetic model outage", 503)
				return
			}
			var input nativeTranslationInput
			_ = json.NewDecoder(r.Body).Decode(&input)
			var items []map[string]string
			for _, item := range input.Items {
				items = append(items, map[string]string{"id": item.ID, "text": "번역 " + item.Plain})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case strings.HasPrefix(path, "/v1/novel-source/syosyetu/") && r.Header.Get("Authorization") == "Bearer "+nativeFuenteToken:
			if r.URL.Query().Get("format") == "catalog-source-v1" {
				plans.Add(1)
				_, _ = fmt.Fprint(w, `{"cards":[{"identifier":"n8080zz","title":"合成作品","author":"作者","synopsis":"概要","sourcePosition":0,"rank":6}],"pageInfo":{"current":1},"sourceFetchMs":3}`)
			} else {
				_, _ = fmt.Fprint(w, `{"novelContexts":[{"identifier":"n8080zz"}]}`)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer dependency.Close()
	// 個人 WAV 互換経路を選ぶ。共有 Opus の合成と公開は独立したフィクスチャで検証する。
	origin, stop := launchNativeFixture(t, ctx, bin, dsn, "", dependency.URL, dependency.URL, "",
		"NOVEL_NATIVE_SYOSYETU_HTML_ORIGIN="+dependency.URL, "NOVEL_NATIVE_KAKUYOMU_HTML_ORIGIN="+dependency.URL,
		"NOVEL_NATIVE_RUBY_URL="+dependency.URL, "NOVEL_NATIVE_RUBY_TOKEN="+ownedTestRubyToken,
		"NOVEL_NATIVE_WAV_URL="+dependency.URL, "NOVEL_NATIVE_WAV_TOKEN="+ownedTestWAVToken,
		"NOVEL_NATIVE_ACCOUNT_DELETION_TOKEN="+ownedTestDeleteToken,
		"NOVEL_NATIVE_S3_ENDPOINT="+s3, "NOVEL_NATIVE_S3_BUCKET="+ownedTestS3Bucket, "NOVEL_NATIVE_S3_REGION=us-east-1",
		"NOVEL_NATIVE_S3_ACCESS_KEY="+ownedTestS3Access, "NOVEL_NATIVE_S3_SECRET_KEY="+ownedTestS3Secret)
	defer stop()
	client := &http.Client{Timeout: 10 * time.Second}
	call := func(method, path, token string, data any, status int, code string) nativeResponse {
		t.Helper()
		r := requestNative(t, ctx, client, origin, method, path, token, data)
		if r.status != status || r.code != code {
			t.Fatalf("%s %s: expected %d %s got %d %s %s", method, path, status, code, r.status, r.code, r.body)
		}
		return r
	}
	auth := syntheticActorJWT("ADMIN", "84", time.Now().Add(time.Minute))
	other := syntheticActorJWT("ADMIN", "85", time.Now().Add(time.Minute))
	root := "/api/v1/syosetu"
	reader := root + "/n8080zz/episodes/2"
	call("GET", root+"/genres", auth, nil, 200, "")
	call("GET", root+"/novels/n8080zz", auth, nil, 200, "")
	view := call("GET", reader+"/reader", auth, nil, 200, "")
	var episodeData struct {
		Revision string          `json:"revision"`
		Segments []nativeSegment `json:"segments"`
	}
	if err = json.Unmarshal(view.body, &episodeData); err != nil || len(episodeData.Segments) < 2 ||
		!strings.Contains(string(view.body), "ねこ") || !strings.Contains(string(view.body), "ごうせい") || strings.Contains(string(view.body), "上書き") {
		t.Fatalf("reader source response: %s", view.body)
	}
	parseKey, _ := parseEpisode("syosyetu/n8080zz/2")
	parsed, err := parseNovelHTML(parseKey, syos)
	if err != nil || !segmentNativeSource(parseKey, &parsed) || parsed.Revision != episodeData.Revision {
		t.Fatal("display-only ruby changed the source revision")
	}
	call("GET", "/api/v1/kakuyomu/900719925474099300100/episodes/900719925474099300101/reader", auth, nil, 200, "")

	// カタログ: モデル障害、単一カード再試行、他 actor の共有結果、ID 衝突、取消を通る。
	catalog := root + "/novels/catalog"
	command := map[string]any{"kind": "RANKING", "period": "daily", "genreId": "_201", "language": "ko", "idempotencyKey": "catalog-fixture"}
	failNext.Store(true)
	first := call("POST", catalog, auth, command, 200, "")
	id := ownedSnapshotField(t, first.body, "snapshotId")
	call("GET", catalog+"/"+id, other, nil, 404, "CATALOG_NOT_FOUND")
	ownedPoll(t, func() nativeResponse { return call("GET", catalog+"/"+id, auth, nil, 200, "") }, "PARTIAL")
	call("POST", catalog+"/"+id+"/items/n8080zz/retry", auth, map[string]string{"idempotencyKey": "fixture-retry"}, 200, "")
	final := ownedPoll(t, func() nativeResponse { return call("GET", catalog+"/"+id, auth, nil, 200, "") }, "SUCCEEDED")
	if !strings.Contains(string(final.body), "번역 合成作品") || ownedSnapshotField(t, call("POST", catalog, auth, command, 200, "").body, "snapshotId") != id {
		t.Fatalf("catalog cache or translated response mismatch: %s", final.body)
	}
	shared := call("POST", catalog, other, command, 200, "")
	if ownedSnapshotField(t, shared.body, "state") != "SUCCEEDED" || !strings.Contains(string(shared.body), `"cached":true`) || modelCalls.Load() != 2 || plans.Load() != 2 {
		t.Fatalf("catalog shared result mismatch: %s, source=%d model=%d", shared.body, plans.Load(), modelCalls.Load())
	}
	command["genreId"] = "_202"
	call("POST", catalog, auth, command, 409, "IDEMPOTENCY_CONFLICT")
	call("POST", catalog+"/"+id+"/cancel", auth, nil, 200, "")
	call("POST", catalog+"/"+id+"/items/n8080zz/retry", auth, map[string]string{"idempotencyKey": "cancelled-retry"}, 409, "CATALOG_CANCELLED")

	// 翻訳と四つの旧ボイスを確認し、個人 Qwen は WAV upload からのみ再生する。
	segment := episodeData.Segments[0]
	translation := call("POST", reader+"/translations", auth, map[string]string{"revision": episodeData.Revision, "idempotencyKey": "reader-ko"}, 200, "")
	job := nativeJobSnapshot(t, translation.body).ID
	pollNative(t, ctx, func() nativeResponse { return call("GET", reader+"/translations/"+job, auth, nil, 200, "") }, "SUCCEEDED")
	keys := []string{}
	ep, _ := parseEpisode("syosyetu/n8080zz/2")
	for _, voice := range []string{"marin", "cedar", "fish-audio-01", "fish-audio-02"} {
		provider, model, policy, text, language := "openai", "gpt-4o-mini-tts", "pronunciation-plain-v1-"+voice+"-normal", segment.Plain, "ja"
		if voice == "cedar" {
			language, text = "ko", "번역 "+text
		}
		if strings.HasPrefix(voice, "fish-") {
			provider, model, policy = "fish", "drama-3", voice+"-fixture-v1"
		}
		payload := map[string]any{"revision": episodeData.Revision, "segmentId": segment.ID, "partIndex": 0, "voice": voice, "language": language}
		for _, disposition := range []string{"MISS", "HIT"} {
			response := call("POST", reader+"/audio", auth, payload, 200, "")
			if !strings.Contains(string(response.body), `"provider":"`+provider+`"`) || !strings.Contains(string(response.body), `"cacheDisposition":"`+disposition+`"`) {
				t.Fatalf("WAV voice/disposition mismatch: %s", response.body)
			}
		}
		identity := hash(ep.sourceKey() + "|84|" + language + "|0|" + hash(text) + "|" + policy + "|" + model + "|wav")
		key := "novel/audio/v1/" + identity + "/1.wav"
		if data, err := store.Get(ctx, key); err != nil || !bytes.Equal(data, wav) {
			t.Fatalf("Spring private S3 key verification %s: %v", key, err)
		}
		keys = append(keys, key)
	}
	if wavCalls.Load() != 4 {
		t.Fatalf("warm WAV repeated provider work %d", wavCalls.Load())
	}
	ownedWarmLoad(t, ctx, client, origin, reader, auth, wavCalls.Load(), &wavCalls)
	admin := "/api/v1/admin/novel/audio-preparation/syosetu/n8080zz/2"
	prepared := map[string]any{"revision": episodeData.Revision, "segmentId": segment.ID, "partIndex": 0, "voice": fixtureVoice, "language": "ja"}
	call("POST", reader+"/audio", auth, prepared, 409, "NOVEL_QWEN_AUDIO_NOT_PREPARED")
	call("GET", admin+"?voice="+fixtureVoice, auth, nil, 200, "")
	call("PUT", admin, auth, map[string]any{"revision": episodeData.Revision, "segmentId": segment.ID, "partIndex": 0,
		"voice": fixtureVoice, "textSha256": hash(segment.Plain), "audioBase64": wav}, 200, "")
	call("POST", reader+"/audio", auth, prepared, 200, "")
	call("POST", reader+"/audio", other, prepared, 409, "NOVEL_QWEN_AUDIO_NOT_PREPARED")
	keys = append(keys, "novel/audio/v1/"+hash(ep.sourceKey()+"|84|ja|0|"+hash(segment.Plain)+"|"+fixtureVoice+"-v1|"+preparedModel+"|wav")+"/1.wav")

	// 削除専用資格、完了冪等性、個人 S3 消去、他 actor の結果を検証する。
	deletePath := "/internal/v1/novel/account-deletions/84/novel-owned-fixture"
	call("PUT", deletePath, auth, nil, 401, "NOVEL_SERVICE_AUTH_REQUIRED")
	pendingKey := "novel/audio/v1/" + hash("synthetic-unconfirmed-upload") + "/2.wav"
	if err = store.Put(ctx, pendingKey, wav); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO novel_go_private_write(object_key,actor_id,delete_after) VALUES(?,84,?)`,
		pendingKey, time.Now().Add(time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	call("PUT", deletePath, "Bearer "+ownedTestDeleteToken, nil, 202, "")
	call("GET", reader+"/reader", auth, nil, 403, "ACCOUNT_UNAVAILABLE")
	if _, err = db.ExecContext(ctx, `UPDATE novel_go_private_write SET delete_after=0 WHERE object_key=?`, pendingKey); err != nil {
		t.Fatal(err)
	}
	keys = append(keys, pendingKey)
	call("PUT", deletePath, "Bearer "+ownedTestDeleteToken, nil, 200, "")
	call("PUT", deletePath, "Bearer "+ownedTestDeleteToken, nil, 200, "")

	// 復元した個人行と保留中の WAV を同じ Core 操作で再処理する。
	verifyRestoredAccount(t, ctx, db, store, wav, func(suffix string, status int, code string) nativeResponse {
		return call("PUT", deletePath+suffix, "Bearer "+ownedTestDeleteToken, nil, status, code)
	})
	call("GET", reader+"/reader", auth, nil, 403, "ACCOUNT_UNAVAILABLE")
	call("GET", catalog+"/"+ownedSnapshotField(t, shared.body, "snapshotId"), other, nil, 200, "")
	for _, key := range keys {
		if _, err = store.Get(ctx, key); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("private object survived account delete: %v", err)
		}
	}
	for _, table := range []string{"novel_go_catalog_snapshot", "novel_go_translation", "novel_go_private_asset", "novel_go_private_write", "novel_go_private_link"} {
		var remaining int
		if err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE actor_id=84").Scan(&remaining); err != nil || remaining != 0 {
			t.Fatalf("private rows survived: %s %d %v", table, remaining, err)
		}
	}
	t.Logf("owned_elapsed_ms=%d catalog_source=%d model=%d personal_wav=%d deleted_objects=%d", time.Since(started).Milliseconds(), plans.Load(), modelCalls.Load(), wavCalls.Load(), len(keys))
}

// serveOwnedRuby は固定されたテスト入力に対し、ルビの補完値と既存ルビに衝突する値を同時に返す。
// 出典自身のルビが後処理で上書きされないことを確認するためのアダプター。
func serveOwnedRuby(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Items []novelRubyLine `json:"items"`
	}
	_ = json.NewDecoder(r.Body).Decode(&in)
	result := make([]novelRubyLine, 0, len(in.Items))
	for _, item := range in.Items {
		switch {
		case item.ID == "title" && strings.HasPrefix(item.Text, "合成"):
			result = append(result, novelRubyLine{ID: item.ID, Ruby: []nativeRuby{{0, 2, "合成", "ごうせい"}}})
		case strings.HasPrefix(item.Text, "𠮷猫"):
			result = append(result, novelRubyLine{ID: item.ID, Ruby: []nativeRuby{{0, 2, "𠮷", "よし"}, {2, 3, "猫", "上書き"}}})
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"items": result})
}

// ownedWarmLoad は準備済みの reader に 64 回を四並列で要求し、失敗件数と配信待ち時間を確認する。
// 与えられた合成呼び出し数が一件でも増えればキャッシュ読み取りの回帰として扱う。
func ownedWarmLoad(t *testing.T, ctx context.Context, client *http.Client, origin, reader, auth string, before int32, calls *atomic.Int32) {
	t.Helper()
	durations := make([]time.Duration, 64)
	var group sync.WaitGroup
	var failures atomic.Int32
	started := time.Now()
	for worker := range 4 {
		group.Go(func() {
			for index := worker; index < len(durations); index += 4 {
				start := time.Now()
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+reader+"/reader", nil)
				if err != nil {
					failures.Add(1)
					continue
				}
				req.Header.Set("Authorization", auth)
				res, err := client.Do(req)
				if err != nil {
					failures.Add(1)
					continue
				}
				_, err = readBounded(res.Body, 1<<20)
				res.Body.Close()
				if res.StatusCode != http.StatusOK || err != nil {
					failures.Add(1)
				}
				durations[index] = time.Since(start)
			}
		})
	}

	// 全ワーカーが終了してから、成功数と追加合成がないことを確認して計測値を並べる。
	group.Wait()
	if failures.Load() != 0 || calls.Load() != before {
		t.Fatalf("warm load failures=%d or unexpected WAV calls=%d", failures.Load(), calls.Load()-before)
	}
	slices.Sort(durations)
	t.Logf("warm_reader_requests=64 concurrency=4 elapsed_ms=%d median_us=%d p95_us=%d", time.Since(started).Milliseconds(), durations[31].Microseconds(), durations[60].Microseconds())
}

// ownedBucket は隔離した S3 互換サービスにテスト用バケットを作成し、受け付け可能になるまで待つ。
// 有効な署名で作成した後、誤った資格の取得要求が 403 になることも検証する。
func ownedBucket(t *testing.T, ctx context.Context, store *nativeS3) {
	t.Helper()
	for range 50 {
		response, err := store.request(ctx, http.MethodPut, "/"+ownedTestS3Bucket, nil)
		if err == nil {
			response.Body.Close()
			if response.StatusCode == 200 || response.StatusCode == 409 {
				wrong := *store
				wrong.config.SecretKey = "incorrect-fixture-secret"
				denied, err := wrong.request(ctx, http.MethodGet, "/"+ownedTestS3Bucket, nil)
				if err != nil {
					t.Fatal(err)
				}
				denied.Body.Close()
				if denied.StatusCode != 403 {
					t.Fatalf("S3 did not validate Signature V4: %d", denied.StatusCode)
				}
				return
			}
			t.Logf("S3 bucket readiness status=%d", response.StatusCode)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("local S3 bucket is not available")
}

// serveOwnedWAV は合成 WAV と音声プロファイルを持つローカルのテスト応答を返す。
// プロファイル照会とは別に、合成音を返した回数だけをカウンターに記録する。
func serveOwnedWAV(w http.ResponseWriter, r *http.Request, wav []byte, calls *atomic.Int32) {
	if r.Header.Get("Authorization") != "Bearer "+ownedTestWAVToken {
		http.Error(w, "wrong WAV authority", 401)
		return
	}
	if r.Method == http.MethodGet {
		voice := strings.TrimPrefix(r.URL.Path, "/v1/novel-wav/profiles/")
		profile := novelWAVProfile{Voice: voice, Provider: "openai", Model: "gpt-4o-mini-tts"}
		if strings.HasPrefix(voice, "fish-") {
			profile.Provider, profile.Model, profile.Version = "fish", "drama-3", "fixture-v1"
		}
		_ = json.NewEncoder(w).Encode(profile)
		return
	}

	// プロファイル照会は生成ではないため、WAV を返す分岐だけを計上する。
	calls.Add(1)
	_ = json.NewEncoder(w).Encode(map[string]any{"contentType": "audio/wav", "audioBase64": wav})
}

// ownedSnapshotField は公開 JSON の指定フィールドを文字列として返す。JSON が不正ならテスト失敗、文字列がなければ空文字を返す。
func ownedSnapshotField(t *testing.T, data []byte, field string) string {
	t.Helper()
	var values map[string]any
	if err := json.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	value, _ := values[field].(string)
	return value
}

// ownedPoll はローカル API が期待する状態を返すまで一定回数待ち、到達した応答を返す。
// 到達しなければ最後に観測した本文を付けてテストを失敗させる。
func ownedPoll(t *testing.T, request func() nativeResponse, state string) nativeResponse {
	t.Helper()
	var result nativeResponse
	for range 60 {
		result = request()
		if ownedSnapshotField(t, result.body, "state") == state {
			return result
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("expected catalog state %s: %s", state, result.body)
	return result
}
