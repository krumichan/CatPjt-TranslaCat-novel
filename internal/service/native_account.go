package service

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"translacat/novel/internal/account"
	"translacat/novel/internal/adapters/mysqlaccount"
)

// novelServiceToken はユーザー JWT とは別の内部 HTTP 資格を検証する。
func novelServiceToken(value string) bool {
	return len(value) >= 20 && len(value) <= 256 && !strings.ContainsAny(value, " \t\r\n")
}

// requireNovelActor は既存の移行処理でも退会フェンスを確認し、共有の HTTP エラーに変換する。
func requireNovelActor(ctx context.Context, tx *sql.Tx, actor int64) error {
	return novelActorFailure(mysqlaccount.GuardActor(ctx, tx, actor))
}

// novelActorFailure は退会済みの内部判定を既存の応答コードに変換する。
func novelActorFailure(err error) error {
	if errors.Is(err, account.ErrUnavailable) {
		return &failure{403, "ACCOUNT_UNAVAILABLE", false}
	}
	return err
}
