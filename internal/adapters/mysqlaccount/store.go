// Package mysqlaccount は小説の退会処理が使用する MySQL トランザクションを実装する。
package mysqlaccount

import (
	"context"
	"database/sql"
	"errors"

	"translacat/novel/internal/account"
)

// Store は共有データを保持し、利用者単位の退会状態と私有データを管理する。
type Store struct{ DB *sql.DB }

// LockActor は actor 行を初回だけ作り、業務書き込みと削除受付の順序を固定する。
func LockActor(ctx context.Context, tx *sql.Tx, actor int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO novel_go_actor_lock(actor_id) VALUES(?)
		ON DUPLICATE KEY UPDATE actor_id=actor_id`, actor)
	return err
}

// GuardActor は actor ロック下で遅れて到着した個人書き込みを拒否する。
func GuardActor(ctx context.Context, tx *sql.Tx, actor int64) error {
	if err := LockActor(ctx, tx, actor); err != nil {
		return err
	}
	var op string
	err := tx.QueryRowContext(ctx, `SELECT operation_id FROM novel_go_deleted_actor WHERE actor_id=?`, actor).Scan(&op)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err == nil {
		return account.ErrUnavailable
	}
	return err
}

// PurgeRows は共有原文、共有音声、公開カード翻訳を保持して actor 所有の行を削除する。
func (s Store) PurgeRows(ctx context.Context, actor int64, operation string) (bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if err = LockActor(ctx, tx, actor); err != nil {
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
		return false, account.ErrOperationConflict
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
		// 親を先に削除し、進行中の差分追加が終わってから同じ利用者の残件を消す。
		`DELETE FROM novel_go_translation WHERE actor_id=?`,
		`DELETE FROM novel_go_translation_batch WHERE actor_id=?`,
	}
	for _, statement := range statements {
		if _, err = tx.ExecContext(ctx, statement, actor); err != nil {
			return false, err
		}
	}
	return false, tx.Commit()
}

// DeletableObjects は書き込み猶予が経過した利用者のキーを既存の順序で最大 20 件返す。
func (s Store) DeletableObjects(ctx context.Context, actor int64, now int64) ([]string, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT object_key FROM novel_go_private_write
		WHERE actor_id=? AND delete_after<=? ORDER BY object_key LIMIT 20`, actor, now)
	if err != nil {
		return nil, err
	}
	var keys []string
	for rows.Next() {
		var key string
		if err = rows.Scan(&key); err != nil {
			rows.Close()
			return nil, err
		}
		keys = append(keys, key)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return keys, nil
}

// ForgetObject は保管先で削除に成功したキーの追跡行を取り除く。
func (s Store) ForgetObject(ctx context.Context, actor int64, key string) error {
	_, err := s.DB.ExecContext(ctx, "DELETE FROM novel_go_private_write WHERE actor_id=? AND object_key=?", actor, key)
	return err
}

// Complete は追跡中の私有キーが残っていない場合だけ退会完了を記録する。
func (s Store) Complete(ctx context.Context, actor int64) (bool, error) {
	_, err := s.DB.ExecContext(ctx, `UPDATE novel_go_deleted_actor SET completed=TRUE
		WHERE actor_id=? AND NOT EXISTS (SELECT 1 FROM novel_go_private_write WHERE actor_id=?)`, actor, actor)
	if err != nil {
		return false, err
	}
	var completed bool
	err = s.DB.QueryRowContext(ctx, `SELECT completed FROM novel_go_deleted_actor WHERE actor_id=?`, actor).Scan(&completed)
	return completed, err
}
