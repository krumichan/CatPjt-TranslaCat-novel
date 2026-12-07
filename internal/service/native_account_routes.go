package service

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"strconv"

	"translacat/novel/internal/account"

	"github.com/gin-gonic/gin"
)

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

	// 認証と識別子の検証後に退会処理を呼び出し、既存の公開エラーを選ぶ。
	complete, err := account.Delete(c.Request.Context(), n.accounts, n.objects.(novelPrivateObjects), actor, op)
	switch {
	case errors.Is(err, account.ErrOperationConflict):
		err = &failure{409, "NOVEL_ACCOUNT_DELETION_CONFLICT", false}
	case errors.Is(err, account.ErrObjectUnavailable):
		err = &failure{503, "AUDIO_OBJECT_STORE_UNAVAILABLE", true}
	}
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
