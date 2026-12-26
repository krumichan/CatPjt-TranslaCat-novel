package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"translacat/novel/internal/adapters/mysqlaccount"
	"translacat/novel/internal/adapters/mysqlcatalog"
	"translacat/novel/internal/adapters/mysqlglossary"
	"translacat/novel/internal/adapters/mysqlnarration"
	"translacat/novel/internal/adapters/mysqltranslation"
	"translacat/novel/internal/catalog"
	"translacat/novel/internal/narration"
	"translacat/novel/internal/translation"
	"unicode/utf16"
	"unicode/utf8"
)

const nativeCacheTTL = 10 * time.Minute

var sourceRevision = regexp.MustCompile(`^[a-f0-9]{64}$`)
var nativeModelName = regexp.MustCompile(`^[A-Za-z0-9._:/-]{1,100}$`)

type nativeNovel struct {
	ctx           context.Context
	db            *sql.DB
	accounts      mysqlaccount.Store
	catalogs      catalog.Store
	audioStore    narration.Store
	privateAudio  narration.PrivateStore
	source        sourceProvider
	translator    translationProvider
	translations  translation.Store
	objects       NovelObjectStore
	wav           *nativeHTTPProvider
	wavSlots      chan struct{}
	wavWait       chan struct{}
	ruby          *nativeHTTPProvider
	deletionToken string
	authority     NovelActorAuthority
	model         string
	fingerprint   string
	slots         chan struct{}
	preparer      *preparation
}

// actor は認証ポートが確認した正の利用者 ID を DB の退会済み記録と照合する。退会済みなら 403、DB 障害ならそのエラーを返す。
func (n *nativeNovel) actor(ctx context.Context, authorization string) (int64, error) {
	actor, err := n.authority.Actor(ctx, authorization)
	if err != nil {
		return 0, err
	}
	if actor <= 0 {
		return 0, &failure{403, "NOVEL_ADMIN_REQUIRED", false}
	}

	// 認証が成立した後で退会状態を確認する。行なしだけが処理継続で、DB 障害は認可成功と扱わない。
	var deleted int
	err = n.db.QueryRowContext(ctx, "SELECT 1 FROM novel_go_deleted_actor WHERE actor_id=?", actor).Scan(&deleted)
	if err == nil {
		return 0, &failure{403, "ACCOUNT_UNAVAILABLE", false}
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	return actor, nil
}

// newNative は構成がある場合に、認証、原文・翻訳・音声の接続先、DB とオブジェクト保管を検証して組み立てる。
// 構成の省略は nil を返し、必要な接続先や個人音声の削除機能が不足する場合は初期化に失敗する。
func newNative(ctx context.Context, cfg *NativeConfig, encodedSecret string) (*nativeNovel, error) {
	if cfg == nil {
		return nil, nil
	}

	// 認証ポートの指定を優先し、未指定の構成では既存ゲートウェイの署名契約を使う。
	authority := cfg.Authority
	if authority == nil {
		legacy, err := newGlossary(mysqlglossary.Reader{DB: cfg.DB}, encodedSecret)
		if err != nil {
			return nil, err
		}
		authority = nativeGatewayAuthority{legacy.secret}
	}

	// 原文の標準取得先を先に作り、媒体別の HTML 設定がある場合だけ置き換える。
	upstream, err := nativeProvider(cfg.SourceURL, cfg.SourceToken)
	if err != nil {
		return nil, err
	}
	source, err := novelHTMLSources(upstream, cfg.SyosyetuHTML, cfg.KakuyomuHTML)
	if err != nil {
		return nil, err
	}

	// 音声とルビは有効にされた接続だけを構成する。退会資格は他の接続と共有できない。
	var wav *nativeHTTPProvider
	if cfg.WAVURL != "" || cfg.WAVToken != "" {
		wav, err = nativeProvider(cfg.WAVURL, cfg.WAVToken)
		if err != nil {
			return nil, err
		}
	}
	var ruby *nativeHTTPProvider
	if cfg.RubyURL != "" || cfg.RubyToken != "" {
		ruby, err = nativeProvider(cfg.RubyURL, cfg.RubyToken)
		if err != nil {
			return nil, err
		}
	}
	if cfg.AccountDeletionToken != "" && (!novelServiceToken(cfg.AccountDeletionToken) || cfg.AccountDeletionToken == encodedSecret ||
		cfg.AccountDeletionToken == cfg.WAVToken || cfg.AccountDeletionToken == cfg.SourceToken ||
		cfg.AccountDeletionToken == cfg.TranslationToken || cfg.AccountDeletionToken == cfg.RubyToken) {
		return nil, fmt.Errorf("invalid Novel deletion service token")
	}

	// 読み取りにも DB が必要だが、翻訳接続のない構成でも原文と保存済みの結果を提供する。
	if cfg.DB == nil {
		return nil, fmt.Errorf("native Novel needs DB")
	}
	translation, fingerprint, err := nativeTranslationProvider(cfg, encodedSecret)
	if err != nil {
		return nil, err
	}

	objects := cfg.Objects
	if objects == nil && cfg.S3 != nil {
		objects, err = newNovelS3(*cfg.S3)
		if err != nil {
			return nil, err
		}
	}
	if objects == nil {
		if cfg.ObjectDirectory == "" {
			return nil, fmt.Errorf("native Novel needs an object store")
		}
		objects = nativeDiskStorage{cfg.ObjectDirectory}
	}

	// 個人オブジェクトを作成または削除する構成では、削除機能を初期化時点で確認する。
	if cfg.AccountDeletionToken != "" || wav != nil {
		if _, supported := objects.(novelPrivateObjects); !supported {
			return nil, fmt.Errorf("Novel personal audio needs private object deletion")
		}
	}
	audio := mysqlnarration.Store{DB: cfg.DB}
	return &nativeNovel{ctx: ctx, db: cfg.DB, accounts: mysqlaccount.Store{DB: cfg.DB},
		catalogs: mysqlcatalog.Store{DB: cfg.DB}, audioStore: audio, privateAudio: audio,
		source: source, translator: translation,
		translations: mysqltranslation.New(cfg.DB, requireNovelActor), objects: objects, wav: wav, ruby: ruby,
		wavSlots: make(chan struct{}, 4), wavWait: make(chan struct{}, 24),
		deletionToken: cfg.AccountDeletionToken,
		authority:     authority, model: cfg.TranslationModel, fingerprint: fingerprint, slots: make(chan struct{}, 2)}, nil
}

// nativeTranslationProvider は接続とキャッシュの版を分離する。URL と資格を両方省略した場合だけ
// 実行を無効にし、モデル名と設定の組が残っていれば同じ版の保存済み翻訳を照会できる。
func nativeTranslationProvider(cfg *NativeConfig, encodedSecret string) (translationProvider, string, error) {
	switch cfg.TranslationMode {
	case "", "legacy", "execute":
	default:
		return nil, "", fmt.Errorf("unsupported Novel translation mode")
	}

	// 設定漏れを無効化と取り違えない。接続がある場合は従来のキャッシュ識別子を必須とする。
	connected := cfg.TranslationURL != "" || cfg.TranslationToken != ""
	fingerprint := cfg.TranslationFingerprint
	if connected || cfg.TranslationModel != "" || fingerprint != "" {
		if !nativeModelName.MatchString(cfg.TranslationModel) || !sourceRevision.MatchString(fingerprint) {
			return nil, "", fmt.Errorf("native Novel needs model and Spring options fingerprint")
		}
		if cfg.TranslationMode == "execute" {
			fingerprint = hash(novelExecutionPolicy + "|" + fingerprint)
		}
	}
	if !connected {
		return nil, fingerprint, nil
	}

	// 従来の中継と明示実行の認証を混用せず、無効な接続先から別経路へ切り替えない。
	provider, err := nativeProvider(cfg.TranslationURL, cfg.TranslationToken)
	if err != nil {
		return nil, "", err
	}
	if cfg.TranslationMode != "execute" {
		return provider, fingerprint, nil
	}
	if cfg.TranslationToken == cfg.SourceToken || cfg.TranslationToken == cfg.WAVToken ||
		cfg.TranslationToken == cfg.RubyToken || cfg.TranslationToken == encodedSecret {
		return nil, "", fmt.Errorf("Novel model execution requires a dedicated credential")
	}
	return explicitTranslator{provider}, fingerprint, nil
}

// sourceKey は Java が使う正規化した回の格納キーを返す。
func (ep episode) sourceKey() string {
	return ep.platform + ":" + ep.novel + ":" + ep.id
}

// cachedSource は原文の現在ポインターと対応版を同じクエリで照合し、原文 JSON と取得時刻を読み取る。行がない場合の判定は呼び出し側に任せる。
func (n *nativeNovel) cachedSource(ctx context.Context, ep episode) (nativeSource, int64, error) {
	var source nativeSource
	var value []byte
	var fetched int64
	err := n.db.QueryRowContext(ctx, `SELECT c.source_json,c.fetched_at
		FROM novel_go_source_current c JOIN novel_go_source_revision r
		ON r.source_key=c.source_key AND r.revision=c.revision WHERE c.source_key=?`, ep.sourceKey()).Scan(&value, &fetched)

	// 現在行と対応リビジョンを取得できた場合だけ JSON をデコードする。
	if err == nil {
		err = json.Unmarshal(value, &source)
	}
	return source, fetched, err
}

// sourceFor はキャッシュが古い場合に原文境界を取得し、不変のデータと現在ポインターを一緒に確定する。
func (n *nativeNovel) sourceFor(ctx context.Context, ep episode) (nativeSource, error) {
	stored, fetched, err := n.cachedSource(ctx, ep)
	hadCachedSource := err == nil
	if err == nil && time.Since(time.UnixMilli(fetched)) < nativeCacheTTL {
		return stored, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nativeSource{}, err
	}
	requested := time.Now().UnixMilli()
	fresh, err := n.source.episode(ctx, ep)
	if err != nil {
		// 一時障害では保存済みの原文で読み続ける。削除と不正応答はそのまま返す。
		var upstreamFailure *failure
		if hadCachedSource && ctx.Err() == nil && errors.As(err, &upstreamFailure) &&
			upstreamFailure.retryable && validNativeSource(&stored) && springSourceIdentity(ep, stored) {
			return stored, nil
		}
		return nativeSource{}, err
	}
	if !segmentNativeSource(ep, &fresh) || !validNativeSource(&fresh) || !springSourceIdentity(ep, fresh) {
		return nativeSource{}, &failure{502, "NOVEL_SOURCE_INVALID", false}
	}
	data, err := json.Marshal(fresh)
	if err != nil {
		return nativeSource{}, err
	}

	// 外部アクセスをロックの外で行い、古い読み取りが新しい current を戻さないようにする。
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return nativeSource{}, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_source_revision(source_key,revision,source_json,fetched_at)
		VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE source_json=source_json`, ep.sourceKey(), fresh.Revision, data, requested)
	if err != nil {
		return nativeSource{}, err
	}
	// 本文の版が同じタイトル・目次の更新も、現在スナップショットに限って反映する。
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_source_current(source_key,revision,fetched_at,source_json)
		VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE revision=IF(VALUES(fetched_at)>fetched_at,VALUES(revision),revision),
		source_json=IF(VALUES(fetched_at)>fetched_at,VALUES(source_json),source_json),
		fetched_at=GREATEST(fetched_at,VALUES(fetched_at))`, ep.sourceKey(), fresh.Revision, requested, data)
	if err != nil {
		return nativeSource{}, err
	}
	if err := tx.Commit(); err != nil {
		return nativeSource{}, err
	}
	source, _, err := n.cachedSource(ctx, ep)
	return source, err
}

// validNativeSource は原文の版、段落・区間の順序、長さと UTF-16 ルビ範囲を検証する。未設定のルビ配列は保存用の空配列に変える。
func validNativeSource(source *nativeSource) bool {
	if !sourceRevision.MatchString(source.Revision) ||
		(source.Segmentation != springLegacySegmentation && source.Segmentation != springQuoteSegmentation) ||
		len(source.Segments) == 0 || len(source.Segments) > 3000 || len(source.Title) > 8000 {
		return false
	}

	// 共通の版と件数を先に確定し、その範囲で区間の順序、識別子、文字量を累積確認する。
	ids := make(map[string]bool, len(source.Segments))
	total := 0
	for order := range source.Segments {
		segment := &source.Segments[order]
		if !routeID.MatchString(segment.ID) || ids[segment.ID] || segment.Order != order ||
			segment.ParagraphIndex < 0 || segment.Start < 0 || segment.End < segment.Start {
			return false
		}
		units := utf16.Encode([]rune(segment.Plain))
		ids[segment.ID] = true
		total += len(units)
		if total > 100_000 || len(segment.Plain) > 36_000 || len(segment.Raw) > 72_000 {
			return false
		}

		// 空のルビ配列も保存形式にそろえた後、UTF-16 の位置が実際の本文を指すか確認する。
		if segment.Ruby == nil {
			segment.Ruby = []nativeRuby{}
		}
		if !nativeRubyValid(units, segment.Ruby) {
			return false
		}
	}
	return true
}

// springSourceIdentity は区間から連続する段落を再構成し、Java 互換の原文リビジョンと照合する。事前に構造とリビジョン形式を検証した原文を受け取る。
func springSourceIdentity(ep episode, source nativeSource) bool {
	type paragraph struct {
		pieces []string
		units  int
		ruby   []nativeRuby
	}

	// 区間を元の段落に順番どおり追加する。飛び越した段落や不一致の区間 ID は採用しない。
	var paragraphs []paragraph
	for _, item := range source.Segments {
		index := item.ParagraphIndex
		if index == len(paragraphs) {
			paragraphs = append(paragraphs, paragraph{})
		}
		if index != len(paragraphs)-1 {
			return false
		}
		current := &paragraphs[index]
		chars := len(utf16.Encode([]rune(item.Plain)))
		paragraphID := source.Revision[:16] + "-p" + strconv.Itoa(index)
		if item.Start != current.units || item.End != item.Start+chars || item.Paragraph != paragraphID ||
			item.ID != paragraphID+"-s"+strconv.Itoa(item.Start) {
			return false
		}
		current.pieces = append(current.pieces, item.Plain)
		current.units += chars

		// ルビの位置を区間内から段落内の位置に戻してから、段落全体のリビジョンを照合する。
		for _, ruby := range item.Ruby {
			current.ruby = append(current.ruby, nativeRuby{Start: item.Start + ruby.Start, End: item.Start + ruby.End,
				Text: ruby.Text, Reading: ruby.Reading})
		}
	}
	var normalized []nativeParagraph
	for _, p := range paragraphs {
		normalized = append(normalized, nativeParagraph{strings.Join(p.pieces, ""), p.ruby})
	}
	return springSourceRevision(ep, source.Segmentation, normalized) == source.Revision
}

// catalogFor はパスと正規化したクエリをキーに、同じカタログの JSON を再利用する。期限切れまたは未取得の場合は再取得し、DB の障害も呼び出し元へ返す。
func (n *nativeNovel) catalogFor(ctx context.Context, route string, query url.Values) (json.RawMessage, error) {
	key := route + "?" + query.Encode()
	var body []byte
	var fetched int64
	err := n.db.QueryRowContext(ctx, `SELECT body_json,fetched_at FROM novel_go_catalog WHERE catalog_key=?`,
		key).Scan(&body, &fetched)
	if err == nil && time.Since(time.UnixMilli(fetched)) < nativeCacheTTL {
		return json.RawMessage(body), nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}

	// ミスまたは期限切れで取得を始める時刻を控える。後から完了した古い取得が新しい行を戻さないようにする。
	requested := time.Now().UnixMilli()
	data, err := n.source.catalog(ctx, route, query)
	if err != nil {
		return nil, err
	}

	// 目次と原題の索引を同時に確定し、索引が失敗した場合は次回取得でやり直す。
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_catalog(catalog_key,body_json,fetched_at) VALUES(?,?,?)
		ON DUPLICATE KEY UPDATE body_json=IF(VALUES(fetched_at)>fetched_at,VALUES(body_json),body_json),
		fetched_at=GREATEST(fetched_at,VALUES(fetched_at))`, key, []byte(data), requested)
	if err != nil {
		return nil, err
	}
	if err = indexOriginTitles(ctx, tx, route, data, requested); err != nil {
		return nil, err
	}
	return data, tx.Commit()
}

// translationTarget は省略時は ko を返す。明示値は空白・大小文字の正規化後に ko と en のみを受理し、空値を含む他の値は 400 として返す。
func translationTarget(value string, present bool) (string, error) {
	if !present {
		return "ko", nil
	}

	// 省略と明示値の検証を分ける。指定された空文字も言語エラーとして扱う。
	target := strings.ToLower(strings.TrimSpace(value))
	if target != "ko" && target != "en" {
		return "", &failure{400, "TRANSLATION_TARGET_LANGUAGE_INVALID", false}
	}
	return target, nil
}

// readerPolicy は Spring の言語別キャッシュポリシー名を返す。
func readerPolicy(target string) string {
	return "novel-" + target + "-v1"
}

// nativeIndex はカクヨムと短編の ID を数値に変換せず既存リンクを生成する。
func nativeIndex(ep episode) string {
	if ep.platform == "kakuyomu" {
		return "https://kakuyomu.jp/works/" + ep.novel
	}
	return "https://ncode.syosetu.com/" + ep.novel + "/"
}

// storyLength は HTML マークアップを含めない原文コードポイントを数える。
func storyLength(text string) int {
	for _, r := range text {
		if !storySpace(r) {
			return utf8.RuneCountInString(text)
		}
	}
	return 0
}

// storySpace は Java SourceText とブラウザーの trim が共通で扱う文字を判定する。
func storySpace(r rune) bool {
	switch r {
	case 0x20, 0xa0, 0x1680, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000, 0xfeff:
		return true
	}
	return r >= 0x09 && r <= 0x0d || r >= 0x2000 && r <= 0x200a
}

// nativeSnapshot は原文と任意のジョブ状態から、Java ReaderSnapshot と互換な区間・進捗・ページ送りを組み立てる。未実行の回は原文準備済みとして返す。
func nativeSnapshot(ep episode, source nativeSource, job *nativeJob, glossary, target string) map[string]any {
	segments := make([]map[string]any, 0, len(source.Segments))
	var state = "SOURCE_READY"
	var id, initial any
	var event int64
	execution := map[string]any{}
	var total, finished, prefix, targets, doneTargets, done int
	contiguous := true
	if job != nil {
		id, state, event, initial = job.ID, job.State, job.Event, job.State
		if state == "RUNNING" || state == "QUEUED" {
			// 途中から閲覧しても、サーバー側の実行権が失効するまで監視できるよう残り時間を返す。
			execution["executionDeadlineMs"] = min(int64(600_000), max(int64(100), job.Lease-time.Now().UnixMilli()))
		}
	}

	// 原文順にジョブの結果とエラーを重ねる。翻訳対象外の空白区間は成功として数える。
	for _, item := range source.Segments {
		size := storyLength(item.Plain)
		total += size
		if size > 0 {
			targets++
		}
		var translated, failureCode any
		status := "PENDING"
		if size == 0 {
			translated, status = "", "SUCCEEDED"
		} else if job != nil {
			if result, ok := job.Results[item.ID]; ok {
				translated, status = result, "SUCCEEDED"
			} else if code := job.Errors[item.ID]; code != "" {
				failureCode, status = code, "FAILED"
			} else if job.State == "FAILED" || job.State == "PARTIAL" || job.State == "CANCELLED" {
				failureCode, status = "TRANSLATION_NOT_GENERATED", "FAILED"
			}
		}

		// 完了量と先頭から続けて読める量を別々に計算する。未完了または失敗を越えた量は先頭分へ足さない。
		if status == "SUCCEEDED" {
			done++
			finished += size
			if size > 0 {
				doneTargets++
			}
			if contiguous {
				prefix += size
			}
		} else {
			contiguous = false
		}
		var korean any
		if target == "ko" {
			korean = translated
		}
		segments = append(segments, map[string]any{
			"id": item.ID, "paragraphId": item.Paragraph, "order": item.Order, "paragraphIndex": item.ParagraphIndex,
			"startOffset": item.Start, "endOffset": item.End, "rawJa": item.Raw, "plainJa": item.Plain, "ko": korean,
			"status": status, "errorCode": failureCode, "rubyTokens": item.Ruby, "translatedText": translated,
		})
	}

	// 区間から進捗を確定してから、既存クライアント用のタイトルとページ送りを返す。
	title := source.DisplayTitle
	if title == "" {
		title = source.Title
	}
	return map[string]any{
		"revision": source.Revision, "segmentationVersion": source.Segmentation,
		"title": map[string]any{"rawJa": source.Title, "ja": title, "ko": nil, "translatedText": nil},
		"pagerInfo": map[string]any{"prevEpisodeId": source.Previous, "nextEpisodeId": source.Next, "indexUrl": nativeIndex(ep),
			"prevIdentifier": source.Previous, "nextIdentifier": source.Next, "listIdentifier": ep.novel},
		"segments": segments, "totalSegments": len(segments), "completedSegments": done, "state": state, "jobId": id,
		"eventSequence": event, "durableComplete": state == "SUCCEEDED", "policyVersion": readerPolicy(target),
		"glossaryVersion": glossary, "traceId": nil, "runTraceId": nil, "audioPolicyVersion": "pronunciation-plain-v1-marin-normal",
		"progress": map[string]int{"sourceCodePoints": total, "completedSourceCodePoints": finished, "contiguousPrefixCodePoints": prefix,
			"totalTargetSegments": targets, "completedTargetSegments": doneTargets},
		"execution": execution, "timings": map[string]any{}, "recovery": nil, "initialAttemptState": initial, "targetLanguage": target,
	}
}
