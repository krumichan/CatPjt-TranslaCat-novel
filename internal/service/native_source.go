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
	"unicode/utf16"
	"unicode/utf8"
)

const nativeCacheTTL = 10 * time.Minute

var sourceRevision = regexp.MustCompile(`^[a-f0-9]{64}$`)
var nativeModelName = regexp.MustCompile(`^[A-Za-z0-9._:/-]{1,100}$`)

type nativeNovel struct {
	ctx           context.Context
	db            *sql.DB
	source        sourceProvider
	translator    translationProvider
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

// actor は差し替えた認可ポートでも正の actor だけを採用する。
func (n *nativeNovel) actor(ctx context.Context, authorization string) (int64, error) {
	actor, err := n.authority.Actor(ctx, authorization)
	if err != nil {
		return 0, err
	}
	if actor <= 0 {
		return 0, &failure{403, "NOVEL_ADMIN_REQUIRED", false}
	}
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

// newNative は互換プロキシと異なるデータ所有権で稼働するサービスを構成する。
func newNative(ctx context.Context, cfg *NativeConfig, encodedSecret string) (*nativeNovel, error) {
	if cfg == nil {
		return nil, nil
	}
	authority := cfg.Authority
	if authority == nil {
		legacy, err := newGlossary(SQLGlossary{DB: cfg.DB}, encodedSecret)
		if err != nil {
			return nil, err
		}
		authority = nativeGatewayAuthority{legacy.secret}
	}
	upstream, err := nativeProvider(cfg.SourceURL, cfg.SourceToken)
	if err != nil {
		return nil, err
	}
	source, err := novelHTMLSources(upstream, cfg.SyosyetuHTML, cfg.KakuyomuHTML)
	if err != nil {
		return nil, err
	}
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
	translator, err := nativeProvider(cfg.TranslationURL, cfg.TranslationToken)
	if err != nil {
		return nil, err
	}
	if cfg.DB == nil || !nativeModelName.MatchString(cfg.TranslationModel) || !sourceRevision.MatchString(cfg.TranslationFingerprint) {
		return nil, fmt.Errorf("native Novel needs DB, model and Spring options fingerprint")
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
	if cfg.AccountDeletionToken != "" || wav != nil {
		if _, supported := objects.(novelPrivateObjects); !supported {
			return nil, fmt.Errorf("Novel personal audio needs private object deletion")
		}
	}
	return &nativeNovel{ctx: ctx, db: cfg.DB, source: source, translator: translator, objects: objects, wav: wav, ruby: ruby,
		wavSlots: make(chan struct{}, 4), wavWait: make(chan struct{}, 24),
		deletionToken: cfg.AccountDeletionToken,
		authority:     authority, model: cfg.TranslationModel, fingerprint: cfg.TranslationFingerprint, slots: make(chan struct{}, 2)}, nil
}

// sourceKey は Java が使う正規化した回の格納キーを返す。
func (ep episode) sourceKey() string {
	return ep.platform + ":" + ep.novel + ":" + ep.id
}

// cachedSource は現在ポインターと不変リビジョンを一つの読み取りで取得する。
func (n *nativeNovel) cachedSource(ctx context.Context, ep episode) (nativeSource, int64, error) {
	var source nativeSource
	var value []byte
	var fetched int64
	err := n.db.QueryRowContext(ctx, `SELECT c.source_json,c.fetched_at
		FROM novel_go_source_current c JOIN novel_go_source_revision r
		ON r.source_key=c.source_key AND r.revision=c.revision WHERE c.source_key=?`, ep.sourceKey()).Scan(&value, &fetched)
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

// validNativeSource は ID、並び、長さとフリガナ範囲を検証し、保存形式を正規化する。
func validNativeSource(source *nativeSource) bool {
	if !sourceRevision.MatchString(source.Revision) || (source.Segmentation != springLegacySegmentation && source.Segmentation != springQuoteSegmentation) ||
		len(source.Segments) == 0 || len(source.Segments) > 3000 || len(source.Title) > 8000 {
		return false
	}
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
		if segment.Ruby == nil {
			segment.Ruby = []nativeRuby{}
		}
		if !nativeRubyValid(units, segment.Ruby) {
			return false
		}
	}
	return true
}

// springSourceIdentity は Java と同じフレーミングで原文と Ruby を照合し、回 ID を発行元任せにしない。
func springSourceIdentity(ep episode, source nativeSource) bool {
	type paragraph struct {
		pieces []string
		units  int
		ruby   []nativeRuby
	}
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

// catalogFor は既存カタログ DTO を Go の DB に保存し、同じページ・言語にだけ再利用する。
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
	requested := time.Now().UnixMilli()
	data, err := n.source.catalog(ctx, route, query)
	if err != nil {
		return nil, err
	}
	_, err = n.db.ExecContext(ctx, `INSERT INTO novel_go_catalog(catalog_key,body_json,fetched_at) VALUES(?,?,?)
		ON DUPLICATE KEY UPDATE body_json=IF(VALUES(fetched_at)>fetched_at,VALUES(body_json),body_json),
		fetched_at=GREATEST(fetched_at,VALUES(fetched_at))`, key, []byte(data), requested)
	return data, err
}

// translationTarget は旧リーダーの省略時 ko と明示された en/ko を扱う。
func translationTarget(value string, present bool) (string, error) {
	if !present {
		return "ko", nil
	}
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

// nativeSnapshot は Spring ReaderSnapshot の JSON 項目と進捗を作る。
func nativeSnapshot(ep episode, source nativeSource, job *nativeJob, glossary, target string) map[string]any {
	segments := make([]map[string]any, 0, len(source.Segments))
	var state = "SOURCE_READY"
	var id, initial any
	var event int64
	var total, finished, prefix, targets, doneTargets, done int
	contiguous := true
	if job != nil {
		id, state, event, initial = job.ID, job.State, job.Event, job.State
	}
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
			}
		}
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
		"execution": map[string]any{}, "timings": map[string]any{}, "recovery": nil, "initialAttemptState": initial, "targetLanguage": target,
	}
}
