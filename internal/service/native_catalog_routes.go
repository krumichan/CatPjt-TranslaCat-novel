package service

import (
	"github.com/gin-gonic/gin"
	"net/http"
)

// catalogCommandRoute は認証済みの actor に対し、開始・状態取得・取消・カード単位の再試行を受け付ける。
// 公開と内部の入口で同じ状態を扱い、応答形式だけを入口の契約に合わせる。
func (n *nativeNovel) catalogCommandRoute(public bool, action string) gin.HandlerFunc {
	return func(c *gin.Context) {
		// URL のサイト名と識別子を正規化してから、本文やストレージを扱う。
		platform := c.Param("platform")
		if platform == "syosetu" {
			platform = "syosyetu"
		}
		bad := &failure{400, "NOVEL_CATALOG_REQUEST_INVALID", false}
		id, item := c.Param("id"), c.Param("item")
		if (platform != "syosyetu" && platform != "kakuyomu") ||
			(action != "start" && !novelS3Identifier.MatchString(id)) ||
			(action == "retry" && !novelS3Identifier.MatchString(item)) {
			nativeRouteResult(c, public, nil, bad)
			return
		}

		// 所有者にはミドルウェアで確認した ID、DB 操作には要求の期限を渡す。操作別の本文だけを読む。
		ctx, actor := c.Request.Context(), c.GetInt64(glossaryActorKey)
		var err error
		switch action {
		case "start":
			var in novelCatalogStart
			in.Page = 1
			if err = bindNative(c, &in, 16_384); err == nil {
				id, err = n.startNovelCatalog(ctx, actor, platform, in)
			} else if problem, ok := err.(*failure); ok && problem.status == 400 {
				err = bad
			}
		case "retry":
			var in struct {
				Key string `json:"idempotencyKey"`
			}
			if err = bindNative(c, &in, 4096); err == nil && novelS3Identifier.MatchString(in.Key) {
				err = n.changeNovelCatalog(ctx, actor, platform, id, item, in.Key)
			} else {
				err = bad
			}
		case "cancel":
			err = n.changeNovelCatalog(ctx, actor, platform, id, "", "")
		}
		if err != nil {
			nativeRouteResult(c, public, nil, err)
			return
		}

		// 変更に成功した場合だけ、その操作を反映した現在のスナップショットを返す。
		result, err := n.novelCatalogSnapshot(ctx, actor, platform, id)
		c.Header("Cache-Control", "no-store")
		nativeRouteResult(c, public, result, err)
	}
}

// registerNovelCatalog は旧 REST と内部 Core 連携の catalog job path を登録する。
func (n *nativeNovel) registerNovelCatalog(group *gin.RouterGroup, public bool) {
	path := "/:platform/novels/catalog"
	if !public {
		path = "/catalog/:platform/snapshots"
	}

	// 入口ごとの基底パスを決めてから、共通の状態・取消・再試行を同じグループに登録する。
	catalog := group.Group(path)
	catalog.Handle(http.MethodPost, "", n.catalogCommandRoute(public, "start"))
	catalog.GET("/:id", n.catalogCommandRoute(public, "status"))
	catalog.POST("/:id/items/:item/retry", n.catalogCommandRoute(public, "retry"))
	catalog.POST("/:id/cancel", n.catalogCommandRoute(public, "cancel"))
}
