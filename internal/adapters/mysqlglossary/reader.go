// Package mysqlglossary は旧 Spring と互換の小説辞書を読み取る。
package mysqlglossary

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"translacat/novel/internal/translation"
)

// Reader は最新 Spring の Novel 辞書行を変更せずに読む。
type Reader struct{ DB *sql.DB }

// ReadGlossary は一つの SQL 文で辞書スナップショットを読み、未登録時の旧既定値を返す。
func (s Reader) ReadGlossary(ctx context.Context, workKey string, actor int64, target string) (translation.Glossary, error) {
	out := translation.Glossary{Version: "empty-v1", Terms: map[string]string{}, Target: target}
	var terms []byte
	// 版と語句を同じ行から読み、別々の更新時点を組み合わせない。作品・利用者・言語で検索を限定する。
	err := s.DB.QueryRowContext(ctx, `SELECT glossary_version, terms_json FROM novel_glossary
		WHERE work_key=? AND actor_id=? AND target_language=?`, workKey, actor, target).Scan(&out.Version, &terms)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return translation.Glossary{}, err
	}

	// 未登録時だけ既定辞書を返す。保存済みの内容が壊れていれば空の辞書として扱わず失敗を返す。
	if err := json.Unmarshal(terms, &out.Terms); err != nil || out.Terms == nil {
		return translation.Glossary{}, fmt.Errorf("invalid stored glossary")
	}
	return out, nil
}
