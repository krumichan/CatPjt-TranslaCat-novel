package service

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

// novelServiceToken はユーザー JWT とは別の内部 HTTP 資格を検証する。
func novelServiceToken(value string) bool {
	return len(value) >= 20 && len(value) <= 256 && !strings.ContainsAny(value, " \t\r\n")
}

// lockNovelActor は actor 行を初回だけ作り、業務書き込みと削除受付の順序を固定する。
func lockNovelActor(ctx context.Context, tx *sql.Tx, actor int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO novel_go_actor_lock(actor_id) VALUES(?)
		ON DUPLICATE KEY UPDATE actor_id=actor_id`, actor)
	return err
}

// requireNovelActor は actor ロック下で遅れて到着した個人書き込みを拒否する。
func requireNovelActor(ctx context.Context, tx *sql.Tx, actor int64) error {
	if err := lockNovelActor(ctx, tx, actor); err != nil {
		return err
	}
	var op string
	err := tx.QueryRowContext(ctx, `SELECT operation_id FROM novel_go_deleted_actor WHERE actor_id=?`, actor).Scan(&op)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err == nil {
		return &failure{403, "ACCOUNT_UNAVAILABLE", false}
	}
	return err
}

// deleteAccountRoute は Core の削除ワーカーから同一 operation の継続だけを受け付ける。
func (n *nativeNovel) deleteAccountRoute(c *gin.Context) {
	if subtle.ConstantTimeCompare([]byte(c.GetHeader("Authorization")), []byte("Bearer "+n.deletionToken)) != 1 {
		writeNativeProblem(c, false, 401, "NOVEL_SERVICE_AUTH_REQUIRED", false)
		return
	}
	actor, err := strconv.ParseInt(c.Param("actor"), 10, 64)
	op := c.Param("operation")
	if err != nil || actor <= 0 || !novelS3Identifier.MatchString(op) {
		writeNativeProblem(c, false, 400, "NOVEL_REQUEST_INVALID", false)
		return
	}
	complete, err := n.deleteNovelAccount(c.Request.Context(), actor, op)
	if err != nil {
		nativeRouteResult(c, false, nil, err)
		return
	}
	status, state := http.StatusAccepted, "PENDING"
	if complete {
		status, state = http.StatusOK, "COMPLETED"
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(status, gin.H{"operationId": op, "state": state})
}

// deleteNovelAccount は DB の失効を先に commit し、保存先が回復しても同じ消去を再開する。
func (n *nativeNovel) deleteNovelAccount(ctx context.Context, actor int64, operation string) (bool, error) {
	completed, err := n.purgeNovelRows(ctx, actor, operation)
	if err != nil || completed {
		return completed, err
	}
	rows, err := n.db.QueryContext(ctx, `SELECT object_key FROM novel_go_private_write
		WHERE actor_id=? AND delete_after<=? ORDER BY object_key LIMIT 20`, actor, time.Now().UnixMilli())
	if err != nil {
		return false, err
	}
	var keys []string
	for rows.Next() {
		var key string
		if err = rows.Scan(&key); err != nil {
			rows.Close()
			return false, err
		}
		keys = append(keys, key)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return false, err
	}
	// 不確実な PUT の猶予中は完了にしない。削除は同じ WAV キーに対して冪等である。
	store := n.objects.(novelPrivateObjects)
	for _, key := range keys {
		if err = store.DeletePrivate(ctx, key); err != nil {
			return false, &failure{503, "AUDIO_OBJECT_STORE_UNAVAILABLE", true}
		}
		if _, err = n.db.ExecContext(ctx, "DELETE FROM novel_go_private_write WHERE actor_id=? AND object_key=?", actor, key); err != nil {
			return false, err
		}
	}
	_, err = n.db.ExecContext(ctx, `UPDATE novel_go_deleted_actor SET completed=TRUE
		WHERE actor_id=? AND NOT EXISTS (SELECT 1 FROM novel_go_private_write WHERE actor_id=?)`, actor, actor)
	if err != nil {
		return false, err
	}
	err = n.db.QueryRowContext(ctx, `SELECT completed FROM novel_go_deleted_actor WHERE actor_id=?`, actor).Scan(&completed)
	return completed, err
}

// purgeNovelRows は共有原文、共有音声、公開カード翻訳を保持して actor 所有の行を削除する。
func (n *nativeNovel) purgeNovelRows(ctx context.Context, actor int64, operation string) (bool, error) {
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if err = lockNovelActor(ctx, tx, actor); err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, `INSERT IGNORE INTO novel_go_deleted_actor(actor_id,operation_id,completed) VALUES(?,?,FALSE)`, actor, operation)
	if err != nil {
		return false, err
	}
	var bound string
	var completed bool
	err = tx.QueryRowContext(ctx, `SELECT operation_id,completed FROM novel_go_deleted_actor WHERE actor_id=?`, actor).Scan(&bound, &completed)
	if errors.Is(err, sql.ErrNoRows) || err == nil && operation != bound {
		return false, &failure{409, "NOVEL_ACCOUNT_DELETION_CONFLICT", false}
	}
	if err != nil {
		return false, err
	}
	if completed {
		return true, tx.Commit()
	}
	statements := []string{
		`DELETE FROM novel_go_catalog_item WHERE snapshot_id IN (SELECT snapshot_id FROM novel_go_catalog_snapshot WHERE actor_id=?)`,
		`DELETE FROM novel_go_catalog_snapshot WHERE actor_id=?`,
		`DELETE FROM novel_go_catalog_request WHERE actor_id=?`,
		`DELETE FROM novel_go_private_link WHERE actor_id=?`,
		`DELETE FROM novel_go_private_asset WHERE actor_id=?`,
		`DELETE FROM novel_go_glossary WHERE actor_id=?`,
		`DELETE FROM novel_go_idempotency WHERE actor_id=?`,
		`DELETE FROM novel_go_translation WHERE actor_id=?`,
	}
	for _, statement := range statements {
		if _, err = tx.ExecContext(ctx, statement, actor); err != nil {
			return false, err
		}
	}
	return false, tx.Commit()
}
