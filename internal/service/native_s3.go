package service

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

// NovelS3Config は Novel バケットだけにアクセスできる S3 互換資格と固定エンドポイントを指定する。
type NovelS3Config struct {
	Endpoint, Bucket, Region, AccessKey, SecretKey string
}

type nativeS3 struct {
	origin *url.URL
	config NovelS3Config
	client *http.Client
}

var novelBucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)
var novelS3Identifier = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// newNovelS3 は R2 とローカル互換サーバーで同じ path-style オブジェクトキーを使う。
func newNovelS3(cfg NovelS3Config) (*nativeS3, error) {
	// エンドポイントと地域を先に確定してから、署名とパスを作れる設定か確認する。
	origin, err := endpoint(cfg.Endpoint, true)
	if cfg.Region == "" {
		cfg.Region = "auto"
	}
	if err != nil ||
		origin == nil ||
		!novelBucketName.MatchString(cfg.Bucket) ||
		!novelS3Identifier.MatchString(cfg.Region) ||
		!novelS3Identifier.MatchString(cfg.AccessKey) ||
		cfg.SecretKey == "" {
		return nil, fmt.Errorf("invalid Novel S3 configuration")
	}

	// 署名対象と異なるホストへリクエストを送らないよう、検証した origin を保持し redirect を止める。
	return &nativeS3{origin: origin, config: cfg, client: &http.Client{
		Transport: transport(), Timeout: 15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// Put は試行番号つきの一意キーへ完全な音声を保存する。呼び出し元が読み戻して検証する。
func (s *nativeS3) Put(ctx context.Context, key string, data []byte) error {
	_, err := s.object(ctx, http.MethodPut, key, data)
	return err
}

// Get は欠損とストレージ障害を区別して、上限内の完全な音声を返す。
func (s *nativeS3) Get(ctx context.Context, key string) ([]byte, error) {
	return s.object(ctx, http.MethodGet, key, nil)
}

// DeletePrivate は非公開の音声キーを照合して S3 から削除する。
// 許可された WAV の名前に限定し、既に存在しなくても同じキーに対する再送は成功と扱う。
func (s *nativeS3) DeletePrivate(ctx context.Context, key string) error {
	if !privateObjectKey.MatchString(key) {
		return fmt.Errorf("invalid private audio object key")
	}
	_, err := s.object(ctx, http.MethodDelete, key, nil)
	return err
}

// object は由来が不明な URL を受け付けず、Novel の固定パスとバケットだけを使う。
func (s *nativeS3) object(ctx context.Context, method, key string, body []byte) ([]byte, error) {
	if !localObjectKey.MatchString(key) || len(body) > ttsOpusLimit {
		return nil, fmt.Errorf("invalid Novel audio object")
	}

	// キーを検証してから固定バケットへのパスに組み込む。応答本文の所有権はここで回収する。
	send := func() (*http.Response, error) {
		return s.request(ctx, method, "/"+s.config.Bucket+"/"+key, body)
	}
	var res *http.Response
	var err error
	// 共有 Opus は同じ保存試行のキーとバイト列のまま回復する。再予約、再合成や削除は行わない。
	if (method == http.MethodGet || method == http.MethodPut) && strings.HasSuffix(key, ".ogg") {
		res, err = recoverAudioHTTP(ctx, false, send)
	} else {
		res, err = send()
	}
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()

	// 読み取りの欠損と削除済みの再試行は別の契約なので、共通の HTTP エラーを作る前に分ける。
	if method == http.MethodGet && res.StatusCode == http.StatusNotFound {
		return nil, os.ErrNotExist
	}
	if method == http.MethodDelete && res.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, fmt.Errorf("Novel object store status %d", res.StatusCode)
	}

	// 読み取り成功時だけ、上限を適用して音声を返す。
	if method == http.MethodGet {
		return readBounded(res.Body, ttsOpusLimit)
	}
	return nil, nil
}

// request は固定文字集合の path と payload を SigV4 で署名し、資格情報を応答へ出さない。
func (s *nativeS3) request(ctx context.Context, method, path string, body []byte) (*http.Response, error) {
	// 保存した origin は共有するため、操作ごとにコピーへパスを設定してから HTTP 要求を作る。
	u := *s.origin
	u.Path = path
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}

	// 書き込み時のメディア型を確定し、最終パスと payload で署名して送る。
	if method == http.MethodPut && strings.HasSuffix(path, ".wav") {
		req.Header.Set("Content-Type", "audio/wav")
	}
	if method == http.MethodPut && strings.HasSuffix(path, ".ogg") {
		req.Header.Set("Content-Type", "audio/ogg")
	}
	s.sign(req, body, time.Now().UTC())
	return s.client.Do(req)
}

// sign は AWS S3 の単一 payload 署名を組み立てる。日付と地域を同一の scope に固定する。
func (s *nativeS3) sign(req *http.Request, body []byte, now time.Time) {
	const algorithm = "AWS4-HMAC-SHA256"
	const names = "host;x-amz-content-sha256;x-amz-date"

	// 送信する本文・エスケープ済みパス・ホストを正規化した署名入力にまとめる。
	sum := sha256.Sum256(body)
	payload := hex.EncodeToString(sum[:])
	date := now.Format("20060102")
	stamp := now.Format("20060102T150405Z")
	headers := "host:" + req.URL.Host + "\nx-amz-content-sha256:" + payload + "\nx-amz-date:" + stamp + "\n"
	canonical := strings.Join([]string{req.Method, req.URL.EscapedPath(), "", headers, names, payload}, "\n")

	// 同じ UTC 日付と地域をスコープと鍵導出の両方に使い、ヘッダーには導出済みの署名を設定する。
	scope := date + "/" + s.config.Region + "/s3/aws4_request"
	key := novelS3HMAC([]byte("AWS4"+s.config.SecretKey), date)
	key = novelS3HMAC(key, s.config.Region)
	key = novelS3HMAC(key, "s3")
	key = novelS3HMAC(key, "aws4_request")
	signature := novelS3HMAC(key, strings.Join([]string{algorithm, stamp, scope, hash(canonical)}, "\n"))
	req.Header.Set("x-amz-date", stamp)
	req.Header.Set("x-amz-content-sha256", payload)
	req.Header.Set("Authorization", algorithm+" Credential="+s.config.AccessKey+"/"+scope+
		", SignedHeaders="+names+", Signature="+hex.EncodeToString(signature))
}

// novelS3HMAC は呼び出し元が指定した鍵と文字列から HMAC-SHA256 の結果を返す。
// S3 署名処理はその結果を次の導出段階に渡す。
func novelS3HMAC(key []byte, material string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(material))
	return mac.Sum(nil)
}
