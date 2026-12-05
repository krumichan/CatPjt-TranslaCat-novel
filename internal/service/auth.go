package service

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

// gatewayActor は BE が委任した短命の管理者 JWT だけを内部 API に許可する。
func gatewayActor(auth string, secret []byte, now time.Time) (int64, *failure) {
	invalid := &failure{401, "INTERNAL_AUTH_INVALID", false}
	if len(auth) > 8192 || !strings.HasPrefix(auth, "Bearer ") {
		return 0, invalid
	}
	parts := strings.Split(strings.TrimPrefix(auth, "Bearer "), ".")
	if len(parts) != 3 {
		return 0, invalid
	}
	encoding := base64.RawURLEncoding.Strict()
	signature, err := encoding.DecodeString(parts[2])
	if err != nil {
		return 0, invalid
	}
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(parts[0] + "." + parts[1]))
	if !hmac.Equal(signature, mac.Sum(nil)) {
		return 0, invalid
	}

	// 署名検証後にクレームを読み、アルゴリズム、用途、期限、発行元を固定する。
	var header struct {
		Alg string `json:"alg"`
	}
	var claims struct {
		Issuer    string          `json:"iss"`
		Audience  json.RawMessage `json:"aud"`
		Actor     string          `json:"sub"`
		Service   string          `json:"service"`
		Use       string          `json:"tokenUse"`
		Roles     []string        `json:"roles"`
		Issued    *int64          `json:"iat"`
		Expire    *int64          `json:"exp"`
		NotBefore *int64          `json:"nbf"`
	}
	head, headErr := encoding.DecodeString(parts[0])
	body, bodyErr := encoding.DecodeString(parts[1])
	if headErr != nil || bodyErr != nil || json.Unmarshal(head, &header) != nil ||
		json.Unmarshal(body, &claims) != nil || header.Alg != "HS256" {
		return 0, invalid
	}
	actor, err := strconv.ParseInt(claims.Actor, 10, 64)
	if err != nil || actor <= 0 || claims.Issuer != "translacat-be" || claims.Service != "translacat-be" ||
		claims.Use != "novel-internal" || !validAudience(claims.Audience) || claims.Issued == nil || claims.Expire == nil {
		return 0, invalid
	}
	epoch := now.Unix()
	if *claims.Issued < epoch-300 || *claims.Issued > epoch+5 || *claims.Expire <= epoch ||
		*claims.Expire < *claims.Issued || *claims.Expire > *claims.Issued+300 ||
		(claims.NotBefore != nil && *claims.NotBefore > epoch) {
		return 0, invalid
	}
	for _, role := range claims.Roles {
		if role == "ADMIN" {
			return actor, nil
		}
	}
	return 0, &failure{403, "NOVEL_ADMIN_REQUIRED", false}
}

// validAudience は内部用の audience があることを確認する。
func validAudience(raw json.RawMessage) bool {
	if bytes.Equal(raw, []byte(`"translacat-novel"`)) {
		return true
	}
	var audiences []string
	if json.Unmarshal(raw, &audiences) != nil {
		return false
	}
	for _, audience := range audiences {
		if audience == "translacat-novel" {
			return true
		}
	}
	return false
}
