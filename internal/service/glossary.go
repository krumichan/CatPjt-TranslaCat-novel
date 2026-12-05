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

	"github.com/gin-gonic/gin"
)

// Glossary は Spring の言語別辞書応答と同じキーを持つ。
type Glossary struct {
	Version string            `json:"version"`
	Terms   map[string]string `json:"terms"`
	Target  string            `json:"targetLanguage"`
}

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
	err := s.DB.QueryRowContext(ctx, `SELECT glossary_version, terms_json FROM novel_glossary
		WHERE work_key=? AND actor_id=? AND target_language=?`, workKey, actor, target).Scan(&out.Version, &terms)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return Glossary{}, err
	}
	if err := json.Unmarshal(terms, &out.Terms); err != nil || out.Terms == nil {
		return Glossary{}, fmt.Errorf("invalid stored glossary")
	}
	return out, nil
}

type internalGlossary struct {
	store  GlossaryReader
	secret []byte
}

// newGlossary は要求の署名鍵が明示された場合にのみ、辞書の独立読み取りを有効化する。
func newGlossary(store GlossaryReader, encoded string) (*internalGlossary, error) {
	if store == nil {
		return nil, nil
	}
	secret, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(secret) < 32 || len(secret) > 128 {
		return nil, fmt.Errorf("invalid NOVEL_INTERNAL_JWT_SECRET_BASE64")
	}
	return &internalGlossary{store: store, secret: secret}, nil
}

const glossaryActorKey = "novel.glossary.actor"

// authenticate は BE の管理者委任を検証し、その actor を次のハンドラーへ渡す。
func (g *internalGlossary) authenticate(c *gin.Context) {
	actor, denied := gatewayActor(c.GetHeader("Authorization"), g.secret, time.Now())
	if denied != nil {
		c.Abort()
		writeProblem(c.Writer, denied.status, denied.code, denied.retryable)
		return
	}
	c.Set(glossaryActorKey, actor)
	c.Next()
}

// serve は REST の入力を検証し、所有する SQL ポートの失敗を再試行可能とする。
func (g *internalGlossary) serve(c *gin.Context) {
	w, r := c.Writer, c.Request
	// BE が渡した actor と対象言語を SQL キーとし、呼び出し元の actorId を採用しない。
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
	target := "ko"
	if r.URL.Query().Has("targetLanguage") {
		target = strings.ToLower(strings.TrimSpace(r.URL.Query().Get("targetLanguage")))
	}
	if target != "ko" && target != "en" {
		writeProblem(w, 400, "TRANSLATION_TARGET_LANGUAGE_INVALID", false)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	result, err := g.store.ReadGlossary(ctx, ep.platform+":"+ep.novel, c.GetInt64(glossaryActorKey), target)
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
