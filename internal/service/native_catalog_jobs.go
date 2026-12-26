package service

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"translacat/novel/internal/catalog"
)

type novelCatalogSelector struct {
	Kind     string  `json:"kind"`
	Period   *string `json:"period"`
	Genre    *string `json:"genreId"`
	Keyword  *string `json:"keyword"`
	Page     int     `json:"page"`
	Language string  `json:"language"`
}

type novelCatalogStart struct {
	novelCatalogSelector
	Key string `json:"idempotencyKey"`
}

type novelCatalogCard = catalog.Card
type novelCatalogPage = catalog.Page

var novelCatalogPeriod = regexp.MustCompile(`^[A-Za-z]{1,20}$`)
var novelCatalogGenre = regexp.MustCompile(`^[A-Za-z0-9_]{1,20}$`)
var novelCatalogFields = []string{"title", "author", "synopsis", "statusText"}

// startNovelCatalog は認可された actor 用に同一 selector の冪等な snapshot を予約する。
func (n *nativeNovel) startNovelCatalog(ctx context.Context, actor int64, platform string, in novelCatalogStart) (string, error) {
	selector := in.novelCatalogSelector
	if !novelS3Identifier.MatchString(in.Key) || selector.Page < 1 || selector.Page > 10000 ||
		(selector.Language != "ja" && selector.Language != "ko" && selector.Language != "en") {
		return "", &failure{400, "NOVEL_CATALOG_REQUEST_INVALID", false}
	}
	query := url.Values{"page": {strconv.Itoa(selector.Page)}, "targetLanguage": {"ja"}}
	route := "/" + platform + "/search/novels"
	switch {
	case selector.Kind == "RANKING" && selector.Period != nil && novelCatalogPeriod.MatchString(*selector.Period) &&
		selector.Genre != nil && novelCatalogGenre.MatchString(*selector.Genre):
		period := strings.ToLower(*selector.Period)
		if platform == "kakuyomu" {
			if period == "total" {
				period = "entire"
			}
			if period != "daily" && period != "weekly" && period != "monthly" && period != "yearly" && period != "entire" {
				return "", &failure{400, "NOVEL_CATALOG_REQUEST_INVALID", false}
			}
		}
		route = "/" + platform + "/ranking/novels/" + period + "/" + *selector.Genre
	case selector.Kind == "SEARCH" && selector.Keyword != nil && strings.TrimSpace(*selector.Keyword) != "" && catalog.UTF16Length(*selector.Keyword) <= 100:
		query.Set("keyword", *selector.Keyword)
	default:
		return "", &failure{400, "NOVEL_CATALOG_REQUEST_INVALID", false}
	}
	selectorJSON, err := catalog.Marshal(selector)
	if err != nil {
		return "", err
	}
	selectorHash := hash(platform + "|" + string(selectorJSON))
	id, prior, err := n.catalogs.StartBinding(ctx, actor, in.Key)
	if err == nil {
		if prior != selectorHash {
			return "", &failure{409, "IDEMPOTENCY_CONFLICT", false}
		}
		return id, nil
	}
	if !errors.Is(err, catalog.ErrBindingMissing) {
		return "", err
	}

	// 保存済みの要求と日本語の原文表示は接続不要。新しい翻訳は原文取得・予約より前に止める。
	if selector.Language != "ja" && n.translator == nil {
		return "", &failure{503, "NOVEL_DEPENDENCY_UNAVAILABLE", true}
	}

	// FE から原文は受け取らず、configured SourcePort に Spring SourcePage DTO を要求する。
	query.Set("format", "catalog-source-v1")
	raw, err := n.source.catalog(ctx, route, query)
	if err != nil {
		return "", &failure{502, "NOVEL_CATALOG_SOURCE_UNAVAILABLE", true}
	}
	var page novelCatalogPage
	if json.Unmarshal(raw, &page) != nil || !catalog.ValidatePage(&page, func(id string) bool { _, ok := parseEpisode(platform + "/" + id + "/1"); return ok }) {
		return "", &failure{502, "NOVEL_CATALOG_SOURCE_INVALID", false}
	}
	// 辞書と共有キーを同じ予約時点で固定し、保存が成功した作業だけキューへ渡す。
	id, work, err := n.catalogs.Reserve(ctx, catalog.Reservation{
		Actor: actor, Platform: platform, Request: in.Key, SelectorHash: selectorHash,
		Selector: selectorJSON, Language: selector.Language, Page: page,
	}, func(card catalog.Card, terms map[string]string) catalog.StagedCard {
		staged := catalog.StagedCard{
			Key: n.novelCatalogCache(platform, selector.Language, card, terms), State: "PENDING",
			TermsJSON: springGlossaryJSON(terms), ResultJSON: []byte("{}"),
			Deadline: time.Now().Add(catalog.QueueWindow).UnixMilli(),
		}
		if selector.Language == "ja" {
			staged.State, staged.ResultJSON = "READY", springGlossaryJSON(card.TextFields())
			staged.Deadline = 0
		}
		return staged
	})
	if err != nil {
		return "", novelCatalogFailure(err)
	}
	n.enqueueNovelCatalog(work)
	return id, nil
}

// novelCatalogCache は原文・翻訳言語・辞書とポリシーを含む、Spring 互換の共有キャッシュキーを生成する。
// 同じ作品データなら利用者とランキング順が変わっても同じ結果を参照できる。
func (n *nativeNovel) novelCatalogCache(platform, language string, card novelCatalogCard, terms map[string]string) string {
	revision := hash(string(springGlossaryJSON(card.TextFields())))
	body := []byte{'['}
	// 旧実装とキーを共有できるように、フィールドと辞書を同じ順序・エンコードでハッシュする。
	for _, value := range []string{"catalog-shared-v1", platform, card.ID, revision, language, "catalog-v1|" + n.fingerprint} {
		body = appendSpringJSONString(body, value)
		body = append(body, ',')
	}
	body = append(body, springGlossaryJSON(terms)...)
	return hash(string(append(body, ']')))
}

// enqueueNovelCatalog はサーバー寿命に束縛されたキューで依存呼び出しの同時数を制限する。
func (n *nativeNovel) enqueueNovelCatalog(work []catalog.Work) {
	if len(work) == 0 {
		return
	}

	// HTTP の切断で予約済みの仕事が消えないよう、待機はサーバーの寿命と別の締切に結び付ける。
	go func() {
		queue, cancel := context.WithTimeout(n.ctx, catalog.QueueWindow)
		defer cancel()
		for _, item := range work {
			select {
			case n.slots <- struct{}{}:
				n.runNovelCatalog(item)
				<-n.slots
			case <-queue.Done():
				return
			}
		}
	}()
}

// runNovelCatalog は共通 cache key を claim してから外部へ出て、同じ試行だけを確定する。
func (n *nativeNovel) runNovelCatalog(work catalog.Work) {
	ctx, cancel := context.WithTimeout(n.ctx, 25*time.Second)
	defer cancel()
	lease := time.Now().Add(30 * time.Second).UnixMilli()
	claimed, err := n.catalogs.Claim(ctx, work.Key, lease, time.Now().UnixMilli())
	if err != nil || !claimed {
		return
	}

	// カードの各欄を元の順に整え、同じリースの試行で外部翻訳を行う。
	fields := work.Card.TextFields()
	items := []nativeSegment{}
	for _, field := range novelCatalogFields {
		if raw := fields[field]; strings.TrimSpace(raw) != "" {
			items = append(items, nativeSegment{ID: field, Paragraph: field, Order: len(items), ParagraphIndex: len(items),
				End: catalog.UTF16Length(raw), Raw: raw, Plain: raw, Ruby: []nativeRuby{}})
		}
	}
	result, err := n.translator.translate(ctx, nativeTranslationInput{Revision: hash(string(springGlossaryJSON(fields))),
		Work: work.Platform + ":" + work.Card.ID, Target: work.Language, Model: n.model,
		Policy: "catalog-v1|" + n.fingerprint, Terms: work.Terms, Items: items})
	state, code := "READY", ""
	if err != nil || len(result) != len(items) {
		state, code = "FAILED", "CATALOG_ALIGNMENT_INVALID"
		if err != nil {
			state, code = "FAILED", "CATALOG_TRANSLATION_FAILED"
		}
	} else {
		for _, item := range items {
			if strings.TrimSpace(result[item.ID]) == "" {
				state, code = "FAILED", "CATALOG_ALIGNMENT_INVALID"
				break
			}
		}
	}
	if state == "FAILED" {
		result = nil
	}
	finish, stop := context.WithTimeout(n.ctx, 4*time.Second)
	defer stop()
	// SQL の一時失敗だけを同じ provider 結果で再試行する。
	for attempt := 0; attempt < 2; attempt++ {
		if n.catalogs.Finish(finish, work.Key, lease, state, code, springGlossaryJSON(result)) == nil {
			return
		}
	}
}

// changeNovelCatalog は取消または再試行を保存し、再試行が確定した場合にだけ作業を投入する。
func (n *nativeNovel) changeNovelCatalog(ctx context.Context, actor int64, platform, id, item, request string) error {
	// 取消は接続なしでも受け付ける。再試行では所有者を確認し、予約状態を変更せずに返す。
	if item != "" && n.translator == nil {
		if _, err := n.catalogs.ReadSnapshot(ctx, actor, platform, id); err != nil {
			return novelCatalogFailure(err)
		}
		return &failure{503, "NOVEL_DEPENDENCY_UNAVAILABLE", true}
	}

	work, err := n.catalogs.Change(ctx, actor, platform, id, item, request)
	if err != nil {
		return novelCatalogFailure(err)
	}
	if work != nil {
		n.enqueueNovelCatalog([]catalog.Work{*work})
	}
	return nil
}

// novelCatalogSnapshot は指定利用者のスナップショットで、到着済みカードを到着順に表示し、未到着も含めた状態と件数を返す。
// 期限切れの作業を先に確定する。対象のスナップショットがない場合は 404、途中の DB・JSON 障害は呼び出し元に返す。
func (n *nativeNovel) novelCatalogSnapshot(ctx context.Context, actor int64, platform, id string) (map[string]any, error) {
	if err := n.catalogs.Expire(ctx, actor, platform, id); err != nil {
		return nil, err
	}

	// 期限切れを確定してから同じ時点のヘッダーとカードを読み、従来の表示契約へ変換する。
	snapshot, err := n.catalogs.ReadSnapshot(ctx, actor, platform, id)
	if err != nil {
		return nil, novelCatalogFailure(err)
	}
	var selected novelCatalogSelector
	if err := json.Unmarshal(snapshot.Selector, &selected); err != nil {
		return nil, err
	}

	items := []map[string]any{}
	var total, ready, failed int
	for _, stored := range snapshot.Items {
		item, state, code := stored.ID, stored.State, stored.ErrorCode
		arrival, cached := stored.Arrival, stored.Cached
		total++
		if state == "READY" {
			ready++
		} else if state == "FAILED" {
			failed++
		}

		// 全件の状態を数えてから表示行を選び、未公開カードの原文や結果を利用者へ渡さない。
		if arrival == 0 {
			continue
		}
		var card novelCatalogCard
		var translations map[string]string
		if err = json.Unmarshal(stored.Source, &card); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(stored.Result, &translations); err != nil {
			return nil, err
		}
		value := map[string]any{"itemId": item, "identifier": card.ID, "rank": card.Rank,
			"sourcePosition": card.Position, "status": state, "genreText": card.Genre, "isShortStory": card.Short,
			"arrivalSequence": arrival, "cached": cached, "errorCode": nil}
		if code != "" {
			value["errorCode"] = code
		}

		// 原文の欄を保持し、対象言語の結果と韓国語用の互換欄を別々に組み立てる。
		for field, raw := range card.TextFields() {
			var translated, ko any
			if text, exists := translations[field]; exists && selected.Language != "ja" {
				translated = text
			} else if state == "READY" && strings.TrimSpace(raw) == "" && selected.Language != "ja" {
				translated = ""
			}
			if selected.Language == "ko" {
				ko = translated
			}
			value[field] = map[string]any{"rawJa": raw, "ja": raw, "ko": ko, "translatedText": translated, "targetLanguage": selected.Language}
		}
		items = append(items, value)
	}

	// 全ての行を読み終えた後にだけ、取消を優先して集計上の状態を確定する。
	state := "RUNNING"
	switch {
	case snapshot.Cancelled:
		state = "CANCELLED"
	case ready == total:
		state = "SUCCEEDED"
	case ready+failed == total:
		state = "PARTIAL"
	}
	return map[string]any{"snapshotId": id, "eventSequence": snapshot.Event, "state": state, "total": total, "ready": ready,
		"failed": failed, "items": items, "selector": snapshot.Selector, "pageInfo": snapshot.Page, "traceId": snapshot.Trace, "sourceFetchMs": snapshot.SourceFetchMS}, nil
}

// novelCatalogFailure はカタログの保存結果を従来の HTTP ステータスと公開コードに変換する。
func novelCatalogFailure(err error) error {
	switch {
	case errors.Is(err, catalog.ErrNotFound):
		return &failure{404, "CATALOG_NOT_FOUND", false}
	case errors.Is(err, catalog.ErrItemNotFound):
		return &failure{404, "CATALOG_ITEM_NOT_FOUND", false}
	case errors.Is(err, catalog.ErrIdempotencyConflict):
		return &failure{409, "IDEMPOTENCY_CONFLICT", false}
	case errors.Is(err, catalog.ErrCancelled):
		return &failure{409, "CATALOG_CANCELLED", false}
	case errors.Is(err, catalog.ErrRetryLimit):
		return &failure{409, "CATALOG_RETRY_LIMIT", false}
	default:
		return novelActorFailure(err)
	}
}
