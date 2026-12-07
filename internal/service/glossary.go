package service

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"translacat/novel/internal/translation"

	"github.com/gin-gonic/gin"
)

// Glossary は旧ルートでも使う互換応答。
type Glossary = translation.Glossary

// GlossaryReader は Novel が所有するスキーマに限定した、利用者・作品・対象言語による辞書読み取りポート。
type GlossaryReader interface {
	ReadGlossary(context.Context, string, int64, string) (Glossary, error)
}

// SQLGlossary は最新 Spring の Novel 辞書行を変更せずに読む。
type SQLGlossary struct{ DB *sql.DB }

// ReadGlossary は一つの SQL 文で辞書スナップショットを読み、未登録時の旧既定値を返す。
func (s SQLGlossary) ReadGlossary(ctx context.Context, workKey string, actor int64, target string) (Glossary, error) {
	out := Glossary{Version: "empty-v1", Terms: map[string]string{}, Target: target}
	var terms []byte
	// 版と語句を同じ行から読み、別々の更新時点を組み合わせない。作品・利用者・言語で検索を限定する。
	err := s.DB.QueryRowContext(ctx, `SELECT glossary_version, terms_json FROM novel_glossary
		WHERE work_key=? AND actor_id=? AND target_language=?`, workKey, actor, target).Scan(&out.Version, &terms)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return Glossary{}, err
	}

	// 未登録時だけ既定辞書を返す。保存済みの内容が壊れていれば空の辞書として扱わず失敗を返す。
	if err := json.Unmarshal(terms, &out.Terms); err != nil || out.Terms == nil {
		return Glossary{}, fmt.Errorf("invalid stored glossary")
	}
	return out, nil
}

type internalGlossary struct {
	store  GlossaryReader
	secret []byte
}

// newGlossary は辞書ストアを指定された場合に、デコード可能な内部署名設定から読み取りハンドラーを作る。
// ストアが未設定なら無効を表す nil を返し、署名の設定が不正ならエラーで起動側に伝える。
func newGlossary(store GlossaryReader, encoded string) (*internalGlossary, error) {
	if store == nil {
		return nil, nil
	}

	// 辞書が有効な場合だけ署名設定を検証し、後続の照合に使える長さであることを確認する。
	secret, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(secret) < 32 || len(secret) > 128 {
		return nil, fmt.Errorf("invalid NOVEL_INTERNAL_JWT_SECRET_BASE64")
	}
	return &internalGlossary{store: store, secret: secret}, nil
}

const glossaryActorKey = "novel.glossary.actor"

// authenticate は BE から渡された管理者委任を照合し、許可された actor ID を後続ハンドラーへ引き継ぐ。
// 照合に失敗した場合はエラー応答を決め、後続ハンドラーを実行しない。
func (g *internalGlossary) authenticate(c *gin.Context) {
	actor, denied := gatewayActor(c.GetHeader("Authorization"), g.secret, time.Now())
	if denied != nil {
		c.Abort()
		writeProblem(c.Writer, denied.status, denied.code, denied.retryable)
		return
	}

	// 照合が通ったときだけ、後続の辞書照会に必要な利用者 ID を設定する。
	c.Set(glossaryActorKey, actor)
	c.Next()
}

// serve は REST の入力を検証し、所有する SQL ポートの失敗を再試行可能とする。
func (g *internalGlossary) serve(c *gin.Context) {
	w, r := c.Writer, c.Request
	// 作品と対応プラットフォームを検査し、有効な作品識別子でだけ辞書検索を準備する。
	ep, valid := parseEpisode(c.Param("platform") + "/" + c.Param("novel") + "/" + c.Param("episode"))
	if !valid {
		code, status := "EPISODE_ID_INVALID", http.StatusBadRequest
		platform := strings.ToLower(c.Param("platform"))
		if platform != "syosetu" && platform != "syosyetu" && platform != "kakuyomu" {
			code, status = "PLATFORM_NOT_SUPPORTED", http.StatusUnprocessableEntity
		}
		writeProblem(w, status, code, false)
		return
	}

	// 省略時は旧クライアントと同じ韓国語を選ぶ。明示された場合は対応言語だけを許可する。
	target := "ko"
	if r.URL.Query().Has("targetLanguage") {
		target = strings.ToLower(strings.TrimSpace(r.URL.Query().Get("targetLanguage")))
	}
	if target != "ko" && target != "en" {
		writeProblem(w, 400, "TRANSLATION_TARGET_LANGUAGE_INVALID", false)
		return
	}

	// 認証ミドルウェアの actor を検索に使い、クライアントの切断と DB の待ち時間の上限を引き継ぐ。
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	result, err := g.store.ReadGlossary(ctx, ep.platform+":"+ep.novel, c.GetInt64(glossaryActorKey), target)

	// 呼び出し元が終了していれば応答しない。内部の待ち時間超過とその他の障害は公開コードを分ける。
	if r.Context().Err() != nil {
		return
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		writeProblem(w, 504, "NOVEL_DATA_TIMEOUT", true)
		return
	}
	if err != nil {
		writeProblem(w, 503, "NOVEL_DATA_UNAVAILABLE", true)
		return
	}
	writeJSON(w, 200, result)
}
