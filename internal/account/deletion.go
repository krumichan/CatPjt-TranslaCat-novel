// Package account は小説サービスの私有データ削除を操作 ID 単位で進める。
package account

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrUnavailable は既に退会を受理した利用者の新しい書き込みを拒否する。
	ErrUnavailable = errors.New("novel account unavailable")
	// ErrOperationConflict は退会が既に別の操作 ID に結び付いていることを示す。
	ErrOperationConflict = errors.New("novel account deletion operation conflict")
	// ErrObjectUnavailable は音声保管先の一時的なエラーを示す。
	ErrObjectUnavailable = errors.New("novel private object store unavailable")
)

// DeletionStore は退会フェンス、消去待ちキー、完了状態を保持する。
type DeletionStore interface {
	PurgeRows(ctx context.Context, actor int64, operation string) (bool, error)
	DeletableObjects(ctx context.Context, actor int64, now int64) ([]string, error)
	ForgetObject(ctx context.Context, actor int64, key string) error
	Complete(ctx context.Context, actor int64) (bool, error)
}

// PrivateObjects は利用者専用の音声を再試行可能な操作で削除する。
type PrivateObjects interface {
	DeletePrivate(ctx context.Context, key string) error
}

// Delete は退会を先に確定し、残件があれば同じ操作 ID で再開できる状態を返す。
func Delete(ctx context.Context, store DeletionStore, objects PrivateObjects, actor int64, operation string) (bool, error) {
	// DB の退会フェンスを確定してから音声を削除する。再点検後も完了済みなら外部削除を行わない。
	completed, err := store.PurgeRows(ctx, actor, operation)
	if err != nil || completed {
		return completed, err
	}

	// 書き込み猶予を終えたキーから削除する。保存先の成功までは再試行に必要な行を残す。
	keys, err := store.DeletableObjects(ctx, actor, time.Now().UnixMilli())
	if err != nil {
		return false, err
	}
	for _, key := range keys {
		if err := objects.DeletePrivate(ctx, key); err != nil {
			return false, ErrObjectUnavailable
		}
		if err := store.ForgetObject(ctx, actor, key); err != nil {
			return false, err
		}
	}

	// 猶予中を含む全キーを確認し、残件が無くなった場合にだけ完了を保存する。
	return store.Complete(ctx, actor)
}
