package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

const originHeader = "site,work_id,episode_id,work_name,episode_name\n"

// TestOriginInput は承認列・上限・旧形式の別名に対する入力境界を確認する。
func TestOriginInput(t *testing.T) {
	for _, input := range []string{
		originHeader, "user_id,work_id,episode_id,work_name,episode_name\n84,n25zz,1,作,回",
		originHeader + "SYOSETU,n25zz,0,作,回",
		originHeader + "SYOSETU,n25zz,1,作,回\nSYOSETU,N25ZZ,1,別,回",
		originHeader + "KAKUYOMU,1,2,作,回,個人列", originHeader + "SYOSETU,n25zz,1,作,\xff",
		originHeader + strings.Repeat("KAKUYOMU,1,2,作,回\n", 4097),
	} {
		if _, err := originBatch(strings.NewReader(input)); err == nil {
			t.Fatal("unexpected approval of non-public or ambiguous input")
		}
	}
}

// verifyOriginImport は実行ファイルの標準入力から通常の原題 API までを確認する。
func verifyOriginImport(t *testing.T, ctx context.Context, binary, dsn string, db *sql.DB, lookup func(string) nativeResponse) {
	t.Helper()

	// 同じ投影を二度適用しても、長い識別子と単編の表示を維持する。
	input := originHeader + "SYOSETU,N25ZZ,0,短い話,\nKAKUYOMU,90071992547409931001,90071992547409931002,物語,月夜\n"
	for range 2 {
		cmd := exec.CommandContext(ctx, binary, "import-origin-titles")
		cmd.Env = []string{"NOVEL_NATIVE_ENABLED=true", "NOVEL_DATABASE_DSN=" + dsn}
		cmd.Stdin = strings.NewReader(input)
		if err := cmd.Run(); err != nil {
			t.Fatalf("offline projection: %v", err)
		}
	}
	for key, expected := range map[string]originTitles{
		"syosetu/n25zz/0": {"短い話", ""},
		"kakuyomu/90071992547409931001/90071992547409931002": {"物語", "月夜"},
	} {
		response := lookup(key)
		var got map[string]originTitles
		if response.status != 200 || json.Unmarshal(response.body, &got) != nil || got[key] != expected {
			t.Fatal("origin route changed the backfilled title")
		}
	}

	// 後続の既存値が相違する場合は先に挿入した原題も残さない。
	conflict := originHeader + "KAKUYOMU,11,12,先行,新規\nSYOSETU,n25zz,short,競合,\n"
	if !errors.Is(ImportOriginTitles(ctx, db, strings.NewReader(conflict)), errOriginInput) {
		t.Fatal("conflicting title accepted")
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM novel_go_origin_title WHERE origin_key LIKE 'kakuyomu:11:%' OR origin_key='kakuyomu:11'").Scan(&count); err != nil || count != 0 {
		t.Fatal("partially applied title projection")
	}
	t.Log("origins: CLI replay, long IDs, short alias, HTTP and conflict rollback passed")
}

// verifyRestoredAccount は隔離 DB と S3 だけで完了後の復元・競合・台帳再適用を確認する。
func verifyRestoredAccount(t *testing.T, ctx context.Context, db *sql.DB, store *nativeS3, wav []byte, request func(string, int, string) nativeResponse) {
	t.Helper()
	execSQL := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}

	// 完了済みの操作に対し、個人行と所有者の台帳が別の時点で復元された状態を作る。
	id := hash("restored-synthetic-private")
	key := "novel/audio/v1/" + id + "/1.wav"
	if err := store.Put(ctx, key, wav); err != nil {
		t.Fatal(err)
	}
	execSQL("INSERT INTO novel_go_glossary VALUES ('fixture',84,'ko','v1','{}'),('fixture',85,'ko','v1','{}')")
	execSQL("INSERT INTO novel_go_private_asset VALUES (?,84,'READY',1,0,?,?,?,1)", id, key, hash("fixture"), len(wav))
	request("-conflict", 409, "NOVEL_ACCOUNT_DELETION_CONFLICT")
	request("", 503, "AUDIO_OBJECT_STORE_UNAVAILABLE")
	if _, err := store.Get(ctx, key); err != nil {
		t.Fatal("untracked private object was removed")
	}

	// 猶予中は 202 のまま待ち、期限経過後の同じ要求だけで完了する。
	execSQL("INSERT INTO novel_go_private_write VALUES (?,84,?)", key, time.Now().Add(time.Minute).UnixMilli())
	request("", 202, "")
	execSQL("UPDATE novel_go_private_write SET delete_after=0 WHERE actor_id=84")
	request("", 200, "")

	// 完了印と復元済み台帳が同時にある場合も短絡しない。他人の用語は消さない。
	if err := store.Put(ctx, key, wav); err != nil {
		t.Fatal(err)
	}
	execSQL("INSERT INTO novel_go_private_write VALUES (?,84,?)", key, time.Now().Add(time.Minute).UnixMilli())
	pending := request("", 202, "")
	if !strings.Contains(string(pending.body), `"state":"PENDING"`) {
		t.Fatal("missing pending state")
	}
	execSQL("UPDATE novel_go_private_write SET delete_after=0 WHERE actor_id=84")
	done := request("", 200, "")
	if !strings.Contains(string(done.body), `"state":"COMPLETED"`) || !strings.Contains(string(done.body), `"operationId":"novel-owned-fixture"`) {
		t.Fatal("unexpected completion contract")
	}
	if _, err := store.Get(ctx, key); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("restored WAV survived replay")
	}
	var actor int64
	if err := db.QueryRowContext(ctx, "SELECT SUM(actor_id) FROM novel_go_glossary WHERE work_key='fixture'").Scan(&actor); err != nil || actor != 85 {
		t.Fatal("incorrect account isolation")
	}
	t.Log("deletion: restored rows, operation conflict, untracked WAV, pending replay, S3 and actor isolation passed")
}
