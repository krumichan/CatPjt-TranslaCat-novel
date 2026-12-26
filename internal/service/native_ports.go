package service

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// NativeConfig は Go が所有する DB と交換可能な原文、翻訳、音声ストレージの境界を指定する。
type NativeConfig struct {
	DB                     *sql.DB
	SourceURL              string
	SourceToken            string
	TranslationMode        string
	TranslationURL         string
	TranslationToken       string
	TranslationModel       string
	TranslationFingerprint string
	ObjectDirectory        string
	S3                     *NovelS3Config
	SyosyetuHTML           string
	KakuyomuHTML           string
	RubyURL                string
	RubyToken              string
	WAVURL                 string
	WAVToken               string
	AccountDeletionToken   string
	Objects                NovelObjectStore
	Authority              NovelActorAuthority
}

// NovelActorAuthority はユーザー入力の ID ではなく、呼び出し資格から認可した actor を返す。
type NovelActorAuthority interface {
	Actor(ctx context.Context, authorization string) (int64, error)
}

type nativeGatewayAuthority struct{ secret []byte }

// Actor は旧 BE が署名した管理者委任を照合し、許可された利用者 ID を返す。
// 要求が取り消されたか委任を検証できない場合は、ID を返さずに対応するエラーを渡す。
func (a nativeGatewayAuthority) Actor(ctx context.Context, authorization string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	// 取り消された要求に権限を付与しないよう、先に期限を確認し、その後で現在時刻の委任を照合する。
	actor, denied := gatewayActor(authorization, a.secret, time.Now())
	if denied != nil {
		return 0, denied
	}
	return actor, nil
}

// NovelObjectStore は公開前後の同一キーに対し、永続 PUT と整合した GET を提供する。
type NovelObjectStore interface {
	Put(ctx context.Context, key string, data []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
}

type novelPrivateObjects interface {
	DeletePrivate(ctx context.Context, key string) error
}

type nativeSegment struct {
	ID             string       `json:"id"`
	Paragraph      string       `json:"paragraphId"`
	Order          int          `json:"order"`
	ParagraphIndex int          `json:"paragraphIndex"`
	Start          int          `json:"startOffset"`
	End            int          `json:"endOffset"`
	Raw            string       `json:"rawJa"`
	Plain          string       `json:"plainJa"`
	Ruby           []nativeRuby `json:"rubyTokens"`
}

type nativeRuby struct {
	Start   int    `json:"startOffset"`
	End     int    `json:"endOffset"`
	Text    string `json:"text"`
	Reading string `json:"reading"`
}

type nativeSource struct {
	Revision     string            `json:"revision"`
	Segmentation string            `json:"segmentationVersion"`
	Title        string            `json:"title"`
	DisplayTitle string            `json:"displayTitle,omitempty"`
	Previous     *string           `json:"prevEpisodeId"`
	Next         *string           `json:"nextEpisodeId"`
	Segments     []nativeSegment   `json:"segments"`
	Paragraphs   []nativeParagraph `json:"paragraphs,omitempty"`
}

type sourceProvider interface {
	episode(context.Context, episode) (nativeSource, error)
	catalog(context.Context, string, url.Values) (json.RawMessage, error)
}

type translationProvider interface {
	translate(context.Context, nativeTranslationInput) (map[string]string, error)
}

type nativeTranslationInput struct {
	Revision string            `json:"revision"`
	Work     string            `json:"sourceKey"`
	Target   string            `json:"targetLanguage"`
	Model    string            `json:"model"`
	Policy   string            `json:"policyVersion"`
	Terms    map[string]string `json:"terms"`
	Items    []nativeSegment   `json:"items"`
}

type nativeHTTPProvider struct {
	origin *url.URL
	token  string
	client *http.Client
}

// nativeProvider は固定のサービス URL と資格情報でのみネットワークに接続する。
func nativeProvider(input, token string) (*nativeHTTPProvider, error) {
	origin, err := endpoint(input, true)
	if err != nil || origin == nil || len(token) < 20 || len(token) > 256 || strings.ContainsAny(token, " \t\r\n") {
		return nil, fmt.Errorf("invalid native Novel dependency configuration")
	}
	client := &http.Client{
		Transport: transport(), Timeout: 20 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &nativeHTTPProvider{origin: origin, token: token, client: client}, nil
}

// episode は正規化済みの作品・回のキーで configured provider から原文を取得する。
// 外部 URL や閲覧者の認証情報を入力から引き継がず、通信・応答の失敗は呼び出し側に返す。
func (p *nativeHTTPProvider) episode(ctx context.Context, key episode) (nativeSource, error) {
	var source nativeSource
	err := p.call(ctx, http.MethodGet, "/v1/novel-source/"+key.platform+"/"+key.novel+"/episodes/"+key.id,
		nil, nil, &source)
	return source, err
}

// catalog は指定のカタログ経路とクエリを原文アダプターへ渡し、旧 BE が使う公開 JSON を返す。
// 取得結果の検証は利用側で行い、通信や JSON 読み取りの失敗は呼び出し元に伝える。
func (p *nativeHTTPProvider) catalog(ctx context.Context, route string, query url.Values) (json.RawMessage, error) {
	var raw json.RawMessage
	err := p.call(ctx, http.MethodGet, "/v1/novel-source"+route, query, nil, &raw)
	return raw, err
}

// translate はモデルに未完了の区間だけを渡し、区間 ID と対応した結果を返す。
func (p *nativeHTTPProvider) translate(ctx context.Context, input nativeTranslationInput) (map[string]string, error) {
	var output struct {
		Items []struct {
			ID   string `json:"id"`
			Text string `json:"text"`
		} `json:"items"`
	}
	err := p.call(ctx, http.MethodPost, "/v1/novel-translation", nil, input, &output)
	if err != nil {
		return nil, err
	}
	items := make(map[string]string, len(output.Items))
	for _, item := range output.Items {
		if _, exists := items[item.ID]; exists {
			return nil, &failure{502, "TRANSLATION_RESPONSE_INVALID", true}
		}
		items[item.ID] = item.Text
	}
	return items, nil
}

// call は依存先の応答を制限し、呼び出し元トークンや本文をエラーに含めない。
func (p *nativeHTTPProvider) call(ctx context.Context, method, path string, query url.Values, input, output any) error {
	var encoded []byte
	if input != nil {
		var err error
		encoded, err = json.Marshal(input)
		if err != nil {
			return err
		}
	}
	u := *p.origin
	u.Path = path
	u.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(encoded))
	if err != nil {
		return err
	}
	// 明示実行だけは AI の小説専用キーで認証する。従来の各サービスには Bearer を維持する。
	if path == novelExecutionPath {
		request.Header.Set("X-API-KEY", p.token)
	} else {
		request.Header.Set("Authorization", "Bearer "+p.token)
	}
	request.Header.Set("Accept", "application/json")
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	result, err := p.client.Do(request)
	if err != nil {
		return &failure{503, "NOVEL_DEPENDENCY_UNAVAILABLE", true}
	}
	defer result.Body.Close()
	if result.StatusCode == http.StatusNotFound {
		return &failure{404, "NOVEL_NOT_FOUND", false}
	}
	if result.StatusCode == http.StatusBadGateway && (path == "/v1/novel-translation" || path == novelExecutionPath) {
		return &failure{502, "TRANSLATION_UPSTREAM_FAILED", true}
	}
	if result.StatusCode != http.StatusOK {
		return &failure{503, "NOVEL_DEPENDENCY_UNAVAILABLE", true}
	}
	var limit int64 = 4 << 20
	if path == "/v1/novel-wav/speech" {
		limit = 6_750_000
	}
	data, err := readBounded(result.Body, limit)
	if err != nil || json.Unmarshal(data, output) != nil {
		return &failure{502, "NOVEL_DEPENDENCY_RESPONSE_INVALID", true}
	}
	return nil
}

var localObjectKey = regexp.MustCompile(`^novel/audio/v1/[a-f0-9]{64}/[1-9][0-9]*[.](ogg|wav)$`)
var privateObjectKey = regexp.MustCompile(`^novel/audio/v1/[a-f0-9]{64}/[1-9][0-9]*[.]wav$`)

type nativeDiskStorage struct{ directory string }

// objectPath は Spring の音声キー形式だけを指定された保存領域で解決する。
func (s nativeDiskStorage) objectPath(key string) (string, error) {
	if !localObjectKey.MatchString(key) {
		return "", fmt.Errorf("invalid Novel audio object key")
	}
	return filepath.Join(s.directory, filepath.FromSlash(key)), nil
}

// Put は一時ファイルを同期してから、完全なオブジェクトを同じディレクトリで確定する。
func (s nativeDiskStorage) Put(ctx context.Context, key string, data []byte) error {
	path, err := s.objectPath(key)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	stage, err := os.CreateTemp(filepath.Dir(path), ".novel-audio-*")
	if err != nil {
		return err
	}
	defer os.Remove(stage.Name())
	if _, err = stage.Write(data); err == nil {
		err = stage.Sync()
	}
	closeErr := stage.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Rename(stage.Name(), path)
}

// Get は許可された音声キーに対応するファイルを上限付きで読み取る。
// 読み取り開始前の取り消し、キーの拒否、存在しないファイルや上限を超えたデータはエラーとして返す。
func (s nativeDiskStorage) Get(ctx context.Context, key string) ([]byte, error) {
	path, err := s.objectPath(key)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// キーと取り消し状態が確定した後にだけファイルを開き、アップロード時と同じ大きさの境界で読む。
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return readBounded(file, ttsOpusLimit)
}

// DeletePrivate は退会処理で指定された利用者専用の WAV を削除する。
// 非公開音声のキー形式だけを受け付ける。対象が既にない場合は成功として返し、削除は同じキーで再試行できる。
func (s nativeDiskStorage) DeletePrivate(ctx context.Context, key string) error {
	if !privateObjectKey.MatchString(key) {
		return fmt.Errorf("invalid private audio object key")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	path, err := s.objectPath(key)
	if err != nil {
		return err
	}

	// 非公開キーを確定してから削除に進み、再送で既に消えた場合も完了として扱う。
	err = os.Remove(path)
	if os.IsNotExist(err) {
		return nil
	}
	return err
}
