package service

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"translacat/novel/internal/adapters/mysqlglossary"
)

var syntheticSecret = []byte("synthetic-novel-verification-key-32")

const glossaryPath = "/internal/v1/novel/kakuyomu/900719925474099300100/episodes/900719925474099300101/glossary"

type glossaryStub func(context.Context, string, int64, string) (Glossary, error)

// ReadGlossary は実スキーマの代わりにテスト用の読み取りを行う。
func (f glossaryStub) ReadGlossary(ctx context.Context, key string, actor int64, target string) (Glossary, error) {
	return f(ctx, key, actor, target)
}

// syntheticJWT は実アカウントのトークンと混同しない検証用 JWT を生成する。
func syntheticJWT(role string, expiry time.Time) string {
	return syntheticActorJWT(role, "73", expiry)
}

// syntheticActorJWT はテスト専用鍵で権限・利用者・有効期限を指定したヘッダー値を作る。
// 対象は合成の署名検証だけで、実際のアカウントやサービスの資格情報には使わない。
func syntheticActorJWT(role, actor string, expiry time.Time) string {
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	claims, _ := json.Marshal(map[string]any{
		"iss": "translacat-be", "aud": []string{"translacat-novel"}, "sub": actor,
		"service": "translacat-be", "tokenUse": "novel-internal",
		"roles": []string{role}, "iat": expiry.Add(-time.Minute).Unix(), "exp": expiry.Unix(),
	})
	unsigned := header + "." + base64.RawURLEncoding.EncodeToString(claims)
	mac := hmac.New(sha256.New, syntheticSecret)
	_, _ = mac.Write([]byte(unsigned))
	return "Bearer " + unsigned + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// callGlossary は任意のクエリと認証値で Gin の GET ルートを呼び、ステータス・ヘッダーと本文の記録を返す。
func callGlossary(app http.Handler, query, auth string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodGet, glossaryPath+query, nil)
	request.Header.Set("Authorization", auth)
	response := httptest.NewRecorder()
	app.ServeHTTP(response, request)
	return response
}

// TestStandaloneGlossaryAuthority は Spring を設定せず、認可と読み取り失敗を再現する。
func TestStandaloneGlossaryAuthority(t *testing.T) {
	unavailable := false
	calls := 0
	port := glossaryStub(func(_ context.Context, key string, actor int64, target string) (Glossary, error) {
		calls++
		if key != "kakuyomu:900719925474099300100" || actor != 73 || target != "en" {
			t.Fatalf("wrong identity: %s %d %s", key, actor, target)
		}
		if unavailable {
			return Glossary{}, errors.New("isolated database unavailable")
		}
		return Glossary{Version: "g1", Terms: map[string]string{"猫": "cat"}, Target: target}, nil
	})
	app, err := New(context.Background(), Config{
		Glossaries: port, InternalSecret: base64.StdEncoding.EncodeToString(syntheticSecret),
	})
	if err != nil {
		t.Fatal(err)
	}

	// 認可違反と古いトークンは、所有する SQL ポートに到達しない。
	now := time.Now()
	for _, check := range []struct {
		token  string
		status int
	}{
		{"", 401}, {syntheticJWT("USER", now.Add(time.Minute)), 403},
		{syntheticJWT("ADMIN", now.Add(-time.Second)), 401},
	} {
		if rec := callGlossary(app, "", check.token); rec.Code != check.status || calls != 0 {
			t.Fatalf("status=%d calls=%d, want %d and no SQL", rec.Code, calls, check.status)
		}
	}
	token := syntheticJWT("ADMIN", now.Add(time.Minute))
	rec := callGlossary(app, "?targetLanguage=%20EN%20&actorId=42", token)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"猫":"cat"`) || calls != 1 {
		t.Fatalf("authorized glossary: %d %s", rec.Code, rec.Body)
	}
	unavailable = true
	rec = callGlossary(app, "?targetLanguage=en", token)
	if rec.Code != 503 || !strings.Contains(rec.Body.String(), `"retryable":true`) {
		t.Fatalf("database outage: %d %s", rec.Code, rec.Body)
	}
}

// TestMySQLGlossaryCompatibility はランナーが所有する分離 DB に対し、現行 SQL を検証する。
func TestMySQLGlossaryCompatibility(t *testing.T) {
	dsn := os.Getenv("NOVEL_TEST_ISOLATED_DSN")
	if dsn == "" {
		t.Skip("no isolated MySQL/TiDB bound for this run")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal("open isolated database")
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// DDL はランナーが作った使い捨てスキーマに限定し、製品起動では実行しない。
	var schema string
	if err := db.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema); err != nil || schema != "novel_go_test" {
		t.Fatal("isolated database guard failed")
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE novel_glossary (
		work_key VARCHAR(120) NOT NULL, actor_id BIGINT NOT NULL,
		glossary_version VARCHAR(80) NOT NULL, terms_json LONGTEXT NOT NULL,
		target_language VARCHAR(8) NOT NULL, PRIMARY KEY (work_key,actor_id,target_language))`); err != nil {
		t.Fatal(err)
	}
	for _, term := range []struct {
		actor                 int64
		version, data, target string
	}{
		{73, "local-ja-ko", `{"猫":"고양이"}`, "ko"},
		{73, "local-ja-en", `{"猫":"cat"}`, "en"},
		{42, "other-actor", `{"猫":"private"}`, "en"},
	} {
		_, err := db.ExecContext(ctx, `INSERT INTO novel_glossary
			(work_key,actor_id,glossary_version,terms_json,target_language) VALUES(?,?,?,?,?)`,
			"kakuyomu:900719925474099300100", term.actor, term.version, term.data, term.target)
		if err != nil {
			t.Fatal(err)
		}
	}
	app, err := New(context.Background(), Config{
		Glossaries: mysqlglossary.Reader{DB: db}, InternalSecret: base64.StdEncoding.EncodeToString(syntheticSecret),
	})
	if err != nil {
		t.Fatal(err)
	}

	// 実 DB の言語・ユーザー分離と旧既定値を通常の HTTP 経路から検証する。
	token := syntheticJWT("ADMIN", time.Now().Add(time.Minute))
	for _, each := range []struct{ query, value string }{{"", "고양이"}, {"?targetLanguage=en", "cat"}} {
		rec := callGlossary(app, each.query, token)
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), each.value) || strings.Contains(rec.Body.String(), "private") {
			t.Fatalf("unexpected isolated glossary response: %d %s", rec.Code, rec.Body)
		}
	}
	empty, err := (mysqlglossary.Reader{DB: db}).ReadGlossary(ctx, "syosyetu:n0001aa", 73, "ko")
	if err != nil || empty.Version != "empty-v1" || empty.Terms == nil || len(empty.Terms) != 0 {
		t.Fatalf("empty glossary: %+v, %v", empty, err)
	}
}
