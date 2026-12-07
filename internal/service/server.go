// Package service は Novel の HTTP 契約と独立実行できる処理を提供する。
package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

// Config はソース・権限と音声合成のアダプターを個別に指定する。
type Config struct {
	BEURL          string
	InternalURL    string
	TTSOrigin      string
	TTSToken       string
	FFmpegPath     string
	Glossaries     GlossaryReader
	InternalSecret string
	Native         *NativeConfig
}

// New は公開 REST と既存の内部 REST を上流に渡し、音声準備をローカルで実行する。
func New(ctx context.Context, cfg Config) (http.Handler, error) {
	be, err := endpoint(cfg.BEURL, true)
	if err != nil {
		return nil, fmt.Errorf("NOVEL_COMPAT_BE_URL: %w", err)
	}
	internal, err := endpoint(cfg.InternalURL, true)
	if err != nil {
		return nil, fmt.Errorf("NOVEL_COMPAT_INTERNAL_URL: %w", err)
	}
	native, err := newNative(ctx, cfg.Native, cfg.InternalSecret)
	if err != nil {
		return nil, err
	}
	if native != nil && (be != nil || internal != nil || cfg.Glossaries != nil) {
		return nil, fmt.Errorf("native Novel and Spring compatibility modes are mutually exclusive")
	}
	glossary, err := newGlossary(cfg.Glossaries, cfg.InternalSecret)
	if err != nil {
		return nil, err
	}
	if be == nil && internal == nil && glossary == nil && native == nil {
		return nil, fmt.Errorf("a Novel compatibility origin is required")
	}
	publicProxy := proxy(be)
	internalProxy := proxy(internal)

	// 準備 API は管理者セッションを検査できる BE と TTS が設定された場合に限る。
	var preparer *preparation
	if cfg.TTSOrigin != "" {
		ttsURL, err := endpoint(cfg.TTSOrigin, true)
		if err != nil || (be == nil && native == nil) || cfg.FFmpegPath == "" ||
			len(cfg.TTSToken) < 20 || len(cfg.TTSToken) > 256 || strings.ContainsAny(cfg.TTSToken, " \t\r\n") {
			return nil, fmt.Errorf("TTS requires NOVEL_SHARED_TTS_URL, NOVEL_SHARED_TTS_TOKEN, an audio store and NOVEL_FFMPEG_PATH")
		}
		client := &http.Client{
			Transport: transport(), Timeout: 70 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
		ttsHTTP := *client
		ttsHTTP.Timeout = 10 * time.Second
		var store audioStore = &springAudio{origin: be, client: client}
		if native != nil {
			store = native
		}
		preparer = newPreparation(ctx, store,
			&ttsClient{origin: ttsURL, client: &ttsHTTP, token: cfg.TTSToken, ffmpeg: cfg.FFmpegPath})
		if native != nil {
			native.preparer = preparer
		}
	}

	// Gin には入出力境界のみを割り当て、Spring へ送る既存のパスとボディーを変えない。
	routes := gin.New()
	routes.RedirectTrailingSlash = false
	if err := routes.SetTrustedProxies(nil); err != nil {
		return nil, err
	}
	routes.Use(gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, _ any) {
		c.Abort()
		writeProblem(c.Writer, http.StatusInternalServerError, "NOVEL_INTERNAL_ERROR", false)
	}))
	routes.GET("/healthz", func(c *gin.Context) { c.Status(http.StatusNoContent) })
	if preparer != nil && native != nil {
		auth := native.nativeAuthority(false)
		routes.POST("/internal/v1/novel-audio/prepare/:platform/:novel/:episode", auth, preparer.serve)
	} else if preparer != nil {
		routes.POST("/internal/v1/novel-audio/prepare/:platform/:novel/:episode", preparer.serve)
	}
	if publicProxy != nil {
		registerPublic(routes, gin.WrapH(publicProxy))
	}
	if glossary != nil {
		protected := routes.Group("/internal/v1/novel", glossary.authenticate)
		protected.GET("/:platform/:novel/episodes/:episode/glossary", glossary.serve)
	}
	if native != nil {
		native.registerNativeRoutes(routes)
	}
	routes.NoRoute(func(c *gin.Context) {
		// まだ移行していない内部ルートは Spring の認可とレスポンスを維持する。
		if internalProxy != nil && strings.HasPrefix(c.Request.URL.Path, "/internal/v1/novel/") {
			internalProxy.ServeHTTP(c.Writer, c.Request)
			return
		}
		writeProblem(c.Writer, http.StatusNotFound, "ROUTE_NOT_FOUND", false)
	})
	return routes, nil
}

// registerPublic は既存契約を持つ小説ルートのみを互換アダプターに接続する。
func registerPublic(routes *gin.Engine, handler gin.HandlerFunc) {
	// Spring の GET/HEAD と、BE が認可する CORS プリフライトを維持する。
	bind := func(group *gin.RouterGroup, path string, methods ...string) {
		group.OPTIONS(path, handler)
		for _, method := range methods {
			group.Handle(method, path, handler)
			if method == http.MethodGet {
				group.HEAD(path, handler)
			}
		}
	}
	reader := routes.Group("/api/v1/:platform/:novel/episodes/:episode")
	bind(reader, "/reader", http.MethodGet)
	bind(reader, "/audio", http.MethodPost)
	bind(reader, "/glossary", http.MethodGet, http.MethodPost)
	bind(reader, "/translations", http.MethodPost)
	bind(reader, "/translations/:job", http.MethodGet)
	bind(reader, "/translations/:job/repair", http.MethodPost)
	bind(reader, "/translations/:job/cancel", http.MethodPost)

	catalog := routes.Group("/api/v1/:platform/novels/catalog")
	bind(catalog, "", http.MethodPost)
	bind(catalog, "/:id", http.MethodGet)
	bind(catalog, "/:id/items/:item/retry", http.MethodPost)
	bind(catalog, "/:id/cancel", http.MethodPost)

	admin := routes.Group("/api/v1/admin/novel/audio-preparation/:platform/:novel")
	bind(admin, "", http.MethodGet)
	bind(admin, "/:episode", http.MethodGet, http.MethodPut)
	bind(admin, "/:episode/publication", http.MethodPut)
}

// endpoint は設定値から HTTP(S) の上流 URL を取得する。空の設定は未構成を表す nil を返す。
// 認証情報・クエリ・フラグメントは許容せず、originOnly の場合はルート以外のパスも拒否する。
func endpoint(raw string, originOnly bool) (*url.URL, error) {
	if raw == "" {
		return nil, nil
	}
	u, err := url.Parse(raw)
	if err != nil ||
		u.Hostname() == "" ||
		(u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil ||
		u.RawQuery != "" ||
		u.Fragment != "" ||
		u.Opaque != "" ||
		(originOnly && u.Path != "" && u.Path != "/") {
		return nil, fmt.Errorf("expected an HTTP(S) URL without credentials, query or fragment")
	}
	return u, nil
}

// transport は接続と応答ヘッダーの時間制限を設定した専用 HTTP トランスポートを返す。
// 上流へ直接接続し、環境変数で選ばれたプロキシには転送しない。
func transport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.DialContext = (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	t.ResponseHeaderTimeout = 65 * time.Second
	return t
}

// proxy は設定済みの Spring へ要求を転送し、バックエンドが返した応答とセッションを維持する。
// 接続先がなければ nil。転送処理に失敗したときは、再試行可能な 502 の公開エラーに変換する。
func proxy(target *url.URL) http.Handler {
	if target == nil {
		return nil
	}

	// 固定した上流へ転送してから、依存先に接続できない場合だけ共通のエラー構造を返す。
	upstream := &httputil.ReverseProxy{
		Transport: transport(),
		Rewrite: func(r *httputil.ProxyRequest) {
			r.Out.URL.Scheme = target.Scheme
			r.Out.URL.Host = target.Host
			r.Out.Host = target.Host
			r.SetXForwarded()
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			writeProblem(w, http.StatusBadGateway, "NOVEL_COMPAT_UPSTREAM_UNAVAILABLE", true)
		},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 組み込み先がキャンセルを持たない場合も、Gin の旧 CloseNotify に依存しない。
		if r.Context().Done() == nil {
			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()
			r = r.WithContext(ctx)
		}
		upstream.ServeHTTP(w, r)
	})
}

// writeProblem は内部 REST と同じエラー形状でゲートウェイの失敗を通知する。
func writeProblem(w http.ResponseWriter, status int, code string, retryable bool) {
	writeJSON(w, status, map[string]any{"code": code, "retryable": retryable})
}

// writeJSON は指定コードと JSON を応答として書き、ブラウザーや共有キャッシュには保存しないよう設定する。
// ヘッダーは先に送るため、後続のエンコード結果で HTTP コードを変更しない。
func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
