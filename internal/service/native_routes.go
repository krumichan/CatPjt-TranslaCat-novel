package service

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"translacat/novel/internal/narration"

	"github.com/gin-gonic/gin"
)

type nativeRoute func(*gin.Context, episode, int64) (any, error)

// registerNativeRoutes は Jetty/Core を必要としない唯一の署名境界で旧パスとアダプター用パスを登録する。
func (n *nativeNovel) registerNativeRoutes(routes *gin.Engine) {
	// Core の退会経路は専用資格を持つときだけ登録し、読者用 JWT を処理するルートグループには入れない。
	if n.deletionToken != "" {
		routes.PUT("/internal/v1/novel/account-deletions/:actor/:operation", n.deleteAccountRoute)
	}
	for _, prefix := range []string{"/api/v1", "/internal/v1/novel"} {
		public := prefix == "/api/v1"
		group := routes.Group(prefix, n.nativeAuthority(public))
		// 追加の参照経路もリーダーと同じ認証を要求する。履歴との結合は Core のみで行う。
		if !public {
			group.POST("/wordbook/origins", n.originsRoute)
			group.GET("/voices", func(c *gin.Context) {
				nativeRouteResult(c, false, narration.VoiceOptions(), nil)
			})
		}
		group.GET("/:platform/genres", n.catalogRoute(public, "genre"))
		group.GET("/:platform/novels/:novel", n.catalogRoute(public, "work"))
		group.GET("/:platform/ranking/novels/:period/:genre", n.catalogRoute(public, "ranking"))
		group.GET("/:platform/search/novels", n.catalogRoute(public, "search"))
		n.registerNovelCatalog(group, public)

		// 共通ミドルウェアで確定した actor を引き継ぎ、読者と管理者向け音声操作を既存の接頭辞へ登録する。
		reader := group.Group("/:platform/:novel/episodes/:episode")
		reader.GET("/reader", nativeReply(public, n.readRoute))
		reader.POST("/translations", nativeReply(public, n.startRoute))
		reader.GET("/translations/:job", nativeReply(public, n.statusRoute))
		reader.POST("/translations/:job/cancel", nativeReply(public, n.cancelRoute))
		reader.POST("/translations/:job/repair", nativeReply(public, n.repairRoute))
		reader.GET("/glossary", nativeReply(public, n.glossaryReadRoute))
		reader.POST("/glossary", nativeReply(public, n.glossaryWriteRoute))
		reader.POST("/audio", nativeReply(public, n.audioRoute))

		admin := group.Group("/admin/novel/audio-preparation/:platform/:novel")
		admin.GET("/:episode", nativeReply(public, n.planRoute))
		admin.PUT("/:episode", nativeReply(public, n.uploadRoute))
		admin.PUT("/:episode/publication", nativeReply(public, n.publishRoute))
	}
}

// nativeAuthority は BE 専用 JWT を要求し、後続ルートで actor を再解釈させない。
func (n *nativeNovel) nativeAuthority(public bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		actor, denied := n.actor(c.Request.Context(), c.GetHeader("Authorization"))
		if denied != nil {
			c.Abort()
			nativeRouteResult(c, public, nil, denied)
			return
		}
		// 認証に成功した場合だけ actor をコンテキストへ入れる。拒否経路では後続ハンドラーを実行しない。
		c.Set(glossaryActorKey, actor)
		c.Next()
	}
}

// nativeReply は URI を変換し、署名から抽出した actor と ctx だけを業務処理へ渡す。
func nativeReply(public bool, handle nativeRoute) gin.HandlerFunc {
	return func(c *gin.Context) {
		platform := strings.ToLower(c.Param("platform"))
		if platform != "syosetu" && platform != "syosyetu" && platform != "kakuyomu" {
			nativeRouteResult(c, public, nil, &failure{422, "PLATFORM_NOT_SUPPORTED", false})
			return
		}
		ep, ok := parseEpisode(c.Param("platform") + "/" + c.Param("novel") + "/" + c.Param("episode"))
		if !ok {
			nativeRouteResult(c, public, nil, &failure{400, "EPISODE_ID_INVALID", false})
			return
		}
		// 媒体と回の正規化が済んでから処理を呼ぶ。応答形状と公開エラーの出力は同じ関数に任せる。
		result, err := handle(c, ep, c.GetInt64(glossaryActorKey))
		nativeRouteResult(c, public, result, err)
	}
}

// nativeRouteResult は BE が包装する生 JSON と、ローカル公開契約の形状を明示的に分ける。
func nativeRouteResult(c *gin.Context, public bool, body any, err error) {
	if c.Request.Context().Err() != nil {
		return
	}
	// 既に切断された接続には書かず、呼び出し側に公開できるエラーだけを既存の応答へ変換する。
	var problem *failure
	switch {
	case errors.As(err, &problem):
		writeNativeProblem(c, public, problem.status, problem.code, problem.retryable)
	case errors.Is(err, context.DeadlineExceeded):
		writeNativeProblem(c, public, 504, "NOVEL_DATA_TIMEOUT", true)
	case err != nil:
		writeNativeProblem(c, public, 503, "NOVEL_DATA_UNAVAILABLE", true)
	case public:
		writeJSON(c.Writer, 200, map[string]any{"resultCode": 200, "message": "OK", "body": body,
			"guid": nil, "createDate": time.Now().In(time.FixedZone("JST", 9*3600)).Format("2006-01-02 15:04:05")})
	default:
		writeJSON(c.Writer, 200, body)
	}
}

// writeNativeProblem は旧公開 Reader の body.code と内部ルートの code を維持する。
func writeNativeProblem(c *gin.Context, public bool, status int, code string, retryable bool) {
	if !public {
		writeProblem(c.Writer, status, code, retryable)
		return
	}
	writeJSON(c.Writer, status, map[string]any{"resultCode": status, "message": code,
		"body": map[string]any{"code": code, "retryable": retryable}, "guid": nil, "createDate": nil})
}

// bindNative は chunked を含む要求を制限し、旧契約の構造で読み取る。
func bindNative(c *gin.Context, dst any, limit int64) error {
	// 厳密な JSON バインドより先に本文へ上限を付け、長さの申告がない要求も過大な本文として扱えるようにする。
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, limit)
	if err := c.ShouldBindWith(dst, strictPreparationBinding{}); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return &failure{413, "REQUEST_TOO_LARGE", false}
		}
		return &failure{400, "NOVEL_REQUEST_INVALID", false}
	}
	return nil
}

// routeTarget は省略と空文字を区別して受け付ける。
func routeTarget(c *gin.Context) (string, error) {
	query := c.Request.URL.Query()
	return translationTarget(query.Get("targetLanguage"), query.Has("targetLanguage"))
}

// bodyTarget は旧 JSON の null・省略を韓国語に設定する。
func bodyTarget(target *string) (string, error) {
	if target == nil {
		return "ko", nil
	}
	return translationTarget(*target, true)
}

// catalogRoute は媒体と画面種別を受け取り、カタログへ渡すパス・ページ・翻訳先を組み立てる。
// 不正な媒体や項目は公開・内部それぞれの契約で返し、接続先へ利用者のセッションを渡さない。
func (n *nativeNovel) catalogRoute(public bool, kind string) gin.HandlerFunc {
	return func(c *gin.Context) {
		// 別名を先に正規化して、許可した媒体の名前だけを下流のパスへ渡す。
		platform := strings.ToLower(c.Param("platform"))
		if platform == "syosetu" {
			platform = "syosyetu"
		}
		if platform != "syosyetu" && platform != "kakuyomu" {
			nativeRouteResult(c, public, nil, &failure{422, "PLATFORM_NOT_SUPPORTED", false})
			return
		}

		// ジャンル一覧以外は翻訳先とページを検証する。ページは指定がない場合だけ 1 を使う。
		route := "/" + platform + "/genres"
		query := url.Values{}
		if kind != "genre" {
			target, err := routeTarget(c)
			if err != nil {
				nativeRouteResult(c, public, nil, err)
				return
			}
			page := 1
			if c.Request.URL.Query().Has("page") {
				page, err = strconv.Atoi(c.Query("page"))
				if err != nil || page < 1 || page > 10000 {
					nativeRouteResult(c, public, nil, &failure{400, "NOVEL_REQUEST_INVALID", false})
					return
				}
			}
			query.Set("page", strconv.Itoa(page))
			query.Set("targetLanguage", target)
		}

		// 閲覧種別に必要な項目だけを検証し、下流が受け付けるカタログのパスを選ぶ。
		switch kind {
		case "work":
			first := "short"
			if platform == "kakuyomu" {
				first = "1"
			}
			ep, ok := parseEpisode(platform + "/" + c.Param("novel") + "/" + first)
			if !ok {
				nativeRouteResult(c, public, nil, &failure{400, "EPISODE_ID_INVALID", false})
				return
			}
			route = "/" + platform + "/novels/" + ep.novel
		case "ranking":
			period, genre := c.Param("period"), c.Param("genre")
			if !routeID.MatchString(period) || !routeID.MatchString(genre) {
				nativeRouteResult(c, public, nil, &failure{400, "NOVEL_REQUEST_INVALID", false})
				return
			}
			route = "/" + platform + "/ranking/novels/" + period + "/" + genre
		case "search":
			keyword := strings.TrimSpace(c.Query("keyword"))
			if keyword == "" || len(keyword) > 256 {
				nativeRouteResult(c, public, nil, &failure{400, "NOVEL_REQUEST_INVALID", false})
				return
			}
			query.Set("keyword", keyword)
			route = "/" + platform + "/search/novels"
		}

		// 入力を確定した後で問い合わせる。クライアントの切断や期限を下流にも伝える。
		result, err := n.catalogFor(c.Request.Context(), route, query)
		nativeRouteResult(c, public, result, err)
	}
}

// readRoute はクエリの翻訳先を検証し、照合済み利用者と対象回の reader スナップショットを返す。
func (n *nativeNovel) readRoute(c *gin.Context, ep episode, actor int64) (any, error) {
	target, err := routeTarget(c)
	if err != nil {
		return nil, err
	}

	// 翻訳先を確定してから、その言語のスナップショットを照会する。
	return n.reader(c.Request.Context(), ep, actor, target)
}

// startRoute は既存コマンドの revision と冪等キーを使い、対象回・利用者・言語の非同期翻訳を開始する。
// 区間を個別指定する入力は開始の契約から外れるため 400 として返す。
func (n *nativeNovel) startRoute(c *gin.Context, ep episode, actor int64) (any, error) {
	// 本文サイズと JSON を確認してから、新規開始で扱えない区間指定を拒否する。
	var in nativeTranslationCommand
	if err := bindNative(c, &in, 350000); err != nil {
		return nil, err
	}
	if in.Segment != "" {
		return nil, &failure{400, "NOVEL_REQUEST_INVALID", false}
	}
	target, err := bodyTarget(in.Target)
	if err != nil {
		return nil, err
	}

	// 翻訳先も確定した時点で、照合済み利用者のコマンドを業務処理へ渡す。
	return n.startTranslation(c.Request.Context(), ep, actor, target, in)
}

// statusRoute は他の利用者または回の仕事を返さない。
func (n *nativeNovel) statusRoute(c *gin.Context, ep episode, actor int64) (any, error) {
	return n.jobStatus(c.Request.Context(), ep, actor, c.Param("job"))
}

// cancelRoute はその仕事の確定済み部分を残して状態を遷移させる。
func (n *nativeNovel) cancelRoute(c *gin.Context, ep episode, actor int64) (any, error) {
	return n.cancelTranslation(c.Request.Context(), ep, actor, c.Param("job"))
}

// repairRoute は所有する現行版の失敗・未生成区間だけを再試行する。
// 実行中または版が一致しない場合は 409、指定した未完了区間がなければ 404 を返す。
func (n *nativeNovel) repairRoute(c *gin.Context, ep episode, actor int64) (any, error) {
	ctx := c.Request.Context()
	// コマンドを解釈する前に所有者と回を照合し、対象の操作が許されているか確かめる。
	job, err := n.ownedJob(ctx, ep, actor, c.Param("job"))
	if err != nil {
		return nil, err
	}

	// 失敗履歴を再利用するため、同じ原文の版と処理対象として記録された区間を要求する。
	var in nativeTranslationCommand
	if err = bindNative(c, &in, 350000); err != nil {
		return nil, err
	}
	if in.Revision != job.Revision {
		return nil, &failure{409, "SOURCE_REVISION_CHANGED", false}
	}

	// 予約に使う原文と辞書を一度だけ読み、元の仕事と照合する。
	in.repair = job
	in.RetryFailed = true
	return n.startTranslation(ctx, ep, actor, job.Target, in)
}

// glossaryReadRoute は翻訳先を検証してから、対象回・利用者・言語の組み合わせに対応する辞書を返す。
func (n *nativeNovel) glossaryReadRoute(c *gin.Context, ep episode, actor int64) (any, error) {
	target, err := routeTarget(c)
	if err != nil {
		return nil, err
	}

	// 利用者と翻訳先を一緒に渡して他の辞書の設定を混ぜない。
	return n.readGlossary(c.Request.Context(), ep, actor, target)
}

// glossaryWriteRoute は対象回・利用者・言語の辞書に用語を保存し、expectedVersion と保存済み版の比較結果を返す。
func (n *nativeNovel) glossaryWriteRoute(c *gin.Context, ep episode, actor int64) (any, error) {
	// JSON フィールドと本文上限は従来の API 契約に従う。
	var in struct {
		Expected string            `json:"expectedVersion"`
		Terms    map[string]string `json:"terms"`
		Target   *string           `json:"targetLanguage"`
	}
	if err := bindNative(c, &in, 350000); err != nil {
		return nil, err
	}
	target, err := bodyTarget(in.Target)
	if err != nil {
		return nil, err
	}

	// 用語と期待版を同時に渡すことで、保存側が同じ更新の中で競合を判定できる。
	return n.saveGlossary(c.Request.Context(), ep, actor, target, in.Expected, in.Terms)
}

// audioRoute は明示された再生区間と原文の一括候補を検証し、指定された一片だけを返す。
func (n *nativeNovel) audioRoute(c *gin.Context, ep episode, actor int64) (any, error) {
	// JSON と翻訳先を確認し、省略時の音声と再生区間の範囲を確定する。
	var in nativePlayback
	if err := bindNative(c, &in, 350000); err != nil {
		return nil, err
	}
	target, err := bodyTarget(in.Target)
	if err != nil {
		return nil, err
	}
	if in.Voice == "" {
		in.Voice = narration.DefaultVoice
	}
	if in.Index < 0 || in.Index > 4095 || in.BufferMs < 0 || in.BufferMs > 3_600_000 ||
		(in.Attempt != nil && (*in.Attempt < 0 || *in.Attempt > 31)) ||
		!routeID.MatchString(in.Segment) || !sourceRevision.MatchString(in.Revision) ||
		!in.validBatchHint() ||
		(in.AfterSegment != "" && (!routeID.MatchString(in.AfterSegment) || !narration.SharedVoice(in.Voice))) {
		return nil, &failure{400, "NOVEL_REQUEST_INVALID", false}
	}

	// 依存先を呼ぶ前に、公開した音声一覧と同じ言語条件で判定する。
	if _, code := narration.VoiceFamily(in.Voice, in.Language); code != "" {
		return nil, &failure{400, code, false}
	}

	// 共有対応の音声だけ先に検索する。未準備以外の障害を個人音声で覆い隠さない。
	ctx := c.Request.Context()
	if narration.SharedVoice(in.Voice) {
		result, err := n.playback(ctx, c.Request.Header, ep, actor, in)
		var problem *failure
		if n.preparer != nil || !errors.As(err, &problem) || problem.code != "NOVEL_QWEN_AUDIO_NOT_PREPARED" {
			return result, err
		}
	}
	return n.renderPrivateWAV(ctx, ep, actor, in, target)
}

// planRoute は形式に応じ、従来の個人 WAV または共有 Opus 計画を返す。
func (n *nativeNovel) planRoute(c *gin.Context, ep episode, actor int64) (any, error) {
	switch c.Query("contentType") {
	case "audio/ogg":
		return n.audioPlan(c.Request.Context(), ep, c.Query("voice"))
	case "", "audio/wav":
		return n.privateWAVPlan(c.Request.Context(), ep, actor, c.Query("voice"))
	default:
		return nil, &failure{422, "AUDIO_PREPARATION_FORMAT_INVALID", false}
	}
}

// uploadRoute は上限付きの既存 base64 JSON を読み取り、個人 WAV または共有音声の保存処理へ渡す。
// 保存と公開は別の操作であり、このルートは公開処理を行わない。
func (n *nativeNovel) uploadRoute(c *gin.Context, ep episode, actor int64) (any, error) {
	var in nativeUpload
	if err := bindNative(c, &in, 6_750_000); err != nil {
		return nil, err
	}

	// 本文を読んだ後で形式を選ぶ。形式が省略された既存クライアントは個人 WAV を使う。
	if in.ContentType == "" || in.ContentType == "audio/wav" {
		return n.uploadPrivateWAV(c.Request.Context(), ep, actor, in)
	}
	return n.savePrepared(c.Request.Context(), ep, in)
}

// publishRoute は現在版についてすべての part の検証を要求する。
func (n *nativeNovel) publishRoute(c *gin.Context, ep episode, _ int64) (any, error) {
	return n.publishAudio(c.Request.Context(), ep, c.Query("revision"), c.Query("voice"))
}
