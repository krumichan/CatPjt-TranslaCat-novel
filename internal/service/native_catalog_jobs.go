package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"translacat/novel/internal/catalog"
	"translacat/novel/internal/identifier"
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

const novelCatalogQueueLimit = 5 * time.Minute

type novelCatalogCard = catalog.Card
type novelCatalogPage = catalog.Page

type novelCatalogWork struct {
	key, platform, language, trace string
	card                           novelCatalogCard
	terms                          map[string]string
}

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
	id, prior, err := n.catalogStartBinding(ctx, n.db, actor, in.Key)
	if err == nil {
		if prior != selectorHash {
			return "", &failure{409, "IDEMPOTENCY_CONFLICT", false}
		}
		return id, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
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
	id, work, err := n.reserveNovelCatalog(ctx, actor, platform, in.Key, selectorHash, selectorJSON, selector.Language, page)
	if err != nil {
		return "", err
	}
	n.enqueueNovelCatalog(work)
	return id, nil
}

type catalogQueries interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// catalogStartBinding は利用者が以前に開始した要求キーを読み、スナップショット ID とセレクターのハッシュを返す。
// 記録がなければ sql.ErrNoRows をそのまま返す。セレクターを比較する処理は呼び出し側が行う。
func (n *nativeNovel) catalogStartBinding(ctx context.Context, storage catalogQueries, actor int64, key string) (string, string, error) {
	var id, selector string
	err := storage.QueryRowContext(ctx, `SELECT s.snapshot_id,s.selector_hash FROM novel_go_catalog_request r
		JOIN novel_go_catalog_snapshot s ON s.snapshot_id=r.target_key
		WHERE r.actor_id=? AND r.kind='start' AND r.request_key=?`, actor, key).Scan(&id, &selector)
	return id, selector, err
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

// reserveNovelCatalog はカード、辞書版、状態、到着順を一つの actor transaction で固定する。
func (n *nativeNovel) reserveNovelCatalog(ctx context.Context, actor int64, platform, request, selectorHash string, selector []byte, language string, page novelCatalogPage) (string, []novelCatalogWork, error) {
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return "", nil, err
	}
	defer tx.Rollback()
	if err = requireNovelActor(ctx, tx, actor); err != nil {
		return "", nil, err
	}

	// actor を確認したロック中に再送を判定し、同じ要求でスナップショットを二重に作らない。
	id, previous, err := n.catalogStartBinding(ctx, tx, actor, request)
	if err == nil {
		if previous != selectorHash {
			return "", nil, &failure{409, "IDEMPOTENCY_CONFLICT", false}
		}
		return id, nil, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", nil, err
	}

	// 新規要求の関連を先に記録し、そのスナップショットにカードと辞書の版を結び付ける。
	id, trace := identifier.NewID(), identifier.NewID()
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_catalog_snapshot(snapshot_id,actor_id,platform,selector_hash,cancelled,
		event_sequence,trace_id,source_fetch_ms,selector_json,page_json) VALUES(?,?,?,?,FALSE,0,?,?,?,?)`,
		id, actor, platform, selectorHash, trace, page.FetchMS, selector, string(page.Page))
	if err != nil {
		return "", nil, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_catalog_request(actor_id,kind,request_key,target_key) VALUES(?,'start',?,?)`, actor, request, id)
	if err != nil {
		return "", nil, err
	}

	// カードごとに翻訳条件を固定する。すでに確定した共通結果を利用できる場合は新しい翻訳を開始しない。
	var work []novelCatalogWork
	var sequence int64
	for _, card := range page.Cards {
		entry := novelCatalogWork{platform: platform, language: language, trace: trace, card: card}
		if language != "ja" {
			var terms []byte
			err = tx.QueryRowContext(ctx, `SELECT terms_json FROM novel_go_glossary WHERE work_key=? AND actor_id=? AND target_language=?`,
				platform+":"+card.ID, actor, language).Scan(&terms)
			if err == nil {
				err = json.Unmarshal(terms, &entry.terms)
			}
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return "", nil, err
			}
		}
		entry.key = n.novelCatalogCache(platform, language, card, entry.terms)
		state, result := "PENDING", []byte("{}")
		deadline := time.Now().Add(novelCatalogQueueLimit).UnixMilli()
		if language == "ja" {
			state, result = "READY", springGlossaryJSON(card.TextFields())
			deadline = 0
		}
		insert, err := tx.ExecContext(ctx, `INSERT IGNORE INTO novel_go_catalog_result(cache_key,state,attempts,lease_until,result_json,error_code)
			VALUES(?,?,0,?,?,'')`, entry.key, state, deadline, result)
		if err != nil {
			return "", nil, err
		}
		added, err := insert.RowsAffected()
		if err != nil {
			return "", nil, err
		}
		err = tx.QueryRowContext(ctx, `SELECT state FROM novel_go_catalog_result WHERE cache_key=? FOR UPDATE`, entry.key).Scan(&state)
		if err != nil {
			return "", nil, err
		}

		// 確定済みの結果にはその場で表示順を割り当て、締切まで待つものだけをワーカー候補に残す。
		var arrived int64
		if state == "READY" || state == "FAILED" {
			sequence++
			arrived = sequence
		}
		if state == "PENDING" {
			work = append(work, entry)
		}
		source, err := catalog.Marshal(card)
		if err != nil {
			return "", nil, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_catalog_item(snapshot_id,item_id,cache_key,source_json,terms_json,
			source_position,arrival_sequence,cached) VALUES(?,?,?,?,?,?,?,?)`, id, card.ID, entry.key, source,
			springGlossaryJSON(entry.terms), card.Position, arrived, state == "READY" && added == 0)
		if err != nil {
			return "", nil, err
		}
	}

	// カードの到着順とスナップショットの採番を同時に確定し、コミットが成功したものだけを呼び出し側が投入する。
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_catalog_snapshot SET event_sequence=? WHERE snapshot_id=?`, sequence, id)
	if err != nil {
		return "", nil, err
	}
	return id, work, tx.Commit()
}

// enqueueNovelCatalog はサーバー寿命に束縛されたキューで依存呼び出しの同時数を制限する。
func (n *nativeNovel) enqueueNovelCatalog(work []novelCatalogWork) {
	if len(work) == 0 {
		return
	}

	// HTTP の切断で予約済みの仕事が消えないよう、待機はサーバーの寿命と別の締切に結び付ける。
	go func() {
		queue, cancel := context.WithTimeout(n.ctx, novelCatalogQueueLimit)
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
func (n *nativeNovel) runNovelCatalog(work novelCatalogWork) {
	ctx, cancel := context.WithTimeout(n.ctx, 25*time.Second)
	defer cancel()
	lease := time.Now().Add(30 * time.Second).UnixMilli()
	claim, err := n.db.ExecContext(ctx, `UPDATE novel_go_catalog_result SET state='RUNNING',attempts=attempts+1,lease_until=?
		WHERE cache_key=? AND state='PENDING' AND lease_until>? AND EXISTS (SELECT 1 FROM novel_go_catalog_item i
		JOIN novel_go_catalog_snapshot s ON s.snapshot_id=i.snapshot_id WHERE i.cache_key=? AND s.cancelled=FALSE)`,
		lease, work.key, time.Now().UnixMilli(), work.key)
	if err != nil {
		return
	}
	count, err := claim.RowsAffected()
	if err != nil || count != 1 {
		return
	}
	fields := work.card.TextFields()
	items := []nativeSegment{}
	for _, field := range novelCatalogFields {
		if raw := fields[field]; strings.TrimSpace(raw) != "" {
			items = append(items, nativeSegment{ID: field, Paragraph: field, Order: len(items), ParagraphIndex: len(items),
				End: catalog.UTF16Length(raw), Raw: raw, Plain: raw, Ruby: []nativeRuby{}})
		}
	}
	result, err := n.translator.translate(ctx, nativeTranslationInput{Revision: hash(string(springGlossaryJSON(fields))),
		Work: work.platform + ":" + work.card.ID, Target: work.language, Model: n.model,
		Policy: "catalog-v1|" + n.fingerprint, Terms: work.terms, Items: items})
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
		if n.finishNovelCatalog(finish, work.key, lease, state, code, result) == nil {
			return
		}
	}
}

// finishNovelCatalog は provider 結果と未取消 snapshot の event を同じ transaction に置く。
func (n *nativeNovel) finishNovelCatalog(ctx context.Context, key string, lease int64, state, code string, result map[string]string) error {
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// 同じリースの試行だけが結果を確定できる。期限切れや再試行で交代した場合はイベントを出さない。
	updated, err := tx.ExecContext(ctx, `UPDATE novel_go_catalog_result SET state=?,lease_until=0,result_json=?,error_code=?
		WHERE cache_key=? AND state='RUNNING' AND lease_until=?`, state, springGlossaryJSON(result), code, key, lease)
	if err != nil {
		return err
	}
	count, err := updated.RowsAffected()
	if err != nil || count != 1 {
		return err
	}

	// 結果と表示順を同じコミットに含め、表示だけ先に進む状態を防ぐ。
	err = publishNovelCatalog(ctx, tx, key, false)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// changeNovelCatalog は cancel を actor 単位に適用し、retry をそのカードの冪等コマンドに制限する。
func (n *nativeNovel) changeNovelCatalog(ctx context.Context, actor int64, platform, id, item, request string) error {
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = requireNovelActor(ctx, tx, actor); err != nil {
		return err
	}

	// 所有者と対象サイトのスナップショットを確認してから変更する。
	var cancelled bool
	var selector []byte
	work := novelCatalogWork{platform: platform}
	err = tx.QueryRowContext(ctx, `SELECT cancelled,selector_json,trace_id FROM novel_go_catalog_snapshot
		WHERE snapshot_id=? AND actor_id=? AND platform=? FOR UPDATE`, id, actor, platform).Scan(&cancelled, &selector, &work.trace)
	if errors.Is(err, sql.ErrNoRows) {
		return &failure{404, "CATALOG_NOT_FOUND", false}
	}
	if err != nil {
		return err
	}

	// 取消はスナップショットだけに反映し、他のスナップショットが参照する共通結果は残す。
	if item == "" {
		_, err = tx.ExecContext(ctx, `UPDATE novel_go_catalog_snapshot SET cancelled=TRUE,event_sequence=event_sequence+1
			WHERE snapshot_id=? AND cancelled=FALSE`, id)
		if err != nil {
			return err
		}
		return tx.Commit()
	}
	if cancelled {
		return &failure{409, "CATALOG_CANCELLED", false}
	}
	var source, terms []byte
	err = tx.QueryRowContext(ctx, `SELECT cache_key,source_json,terms_json FROM novel_go_catalog_item
		WHERE snapshot_id=? AND item_id=?`, id, item).Scan(&work.key, &source, &terms)
	if errors.Is(err, sql.ErrNoRows) {
		return &failure{404, "CATALOG_ITEM_NOT_FOUND", false}
	}
	if err != nil {
		return err
	}

	// 同じ再試行キーなら同じカードの再送として扱い、別のカードに使われたキーは拒否する。
	var prior string
	err = tx.QueryRowContext(ctx, `SELECT target_key FROM novel_go_catalog_request WHERE actor_id=? AND kind='retry' AND request_key=?`, actor, request).Scan(&prior)
	if err == nil {
		if prior != id+":"+item {
			return &failure{409, "IDEMPOTENCY_CONFLICT", false}
		}
		return tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	// 共通結果をロックし、期限と試行回数を確認してから再試行を受理する。
	var state string
	var attempts int
	var lease int64
	err = tx.QueryRowContext(ctx, `SELECT state,attempts,lease_until FROM novel_go_catalog_result WHERE cache_key=? FOR UPDATE`, work.key).Scan(&state, &attempts, &lease)
	if err != nil {
		return err
	}
	retry := state == "FAILED" || (state == "RUNNING" || state == "PENDING") && lease <= time.Now().UnixMilli()
	if retry && attempts >= 3 {
		return &failure{409, "CATALOG_RETRY_LIMIT", false}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_catalog_request(actor_id,kind,request_key,target_key) VALUES(?,'retry',?,?)`, actor, request, id+":"+item)
	if err != nil {
		return err
	}
	if !retry {
		return tx.Commit()
	}

	// 現在の辞書を引き直さず、受理時に保存した元のカード・辞書・言語で再試行を組み立てる。
	var selectValue novelCatalogSelector
	for _, jsonValue := range []struct {
		data   []byte
		output any
	}{{source, &work.card}, {terms, &work.terms}, {selector, &selectValue}} {
		if err = json.Unmarshal(jsonValue.data, jsonValue.output); err != nil {
			return err
		}
	}
	work.language = selectValue.Language
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_catalog_result SET state='PENDING',error_code='',lease_until=? WHERE cache_key=?`,
		time.Now().Add(novelCatalogQueueLimit).UnixMilli(), work.key)
	if err != nil {
		return err
	}
	err = publishNovelCatalog(ctx, tx, work.key, true)
	if err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}

	// コミットの成功後にだけ外部処理へ渡し、保存に失敗した再試行を実行しない。
	n.enqueueNovelCatalog([]novelCatalogWork{work})
	return nil
}

// novelCatalogSnapshot は指定利用者のスナップショットで、到着済みカードを到着順に表示し、未到着も含めた状態と件数を返す。
// 期限切れの作業を先に確定する。対象のスナップショットがない場合は 404、途中の DB・JSON 障害は呼び出し元に返す。
func (n *nativeNovel) novelCatalogSnapshot(ctx context.Context, actor int64, platform, id string) (map[string]any, error) {
	if err := n.expireNovelCatalog(ctx, actor, platform, id); err != nil {
		return nil, err
	}

	// 期限切れ処理の後は読み取りを固定し、ヘッダーとカードを同じ DB スナップショットから作る。
	tx, err := n.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// カードを照会する前に利用者・サイト・スナップショット ID が合うことを確認する。
	var cancelled bool
	var event, fetch int64
	var trace string
	var selector, page json.RawMessage
	err = tx.QueryRowContext(ctx, `SELECT cancelled,event_sequence,trace_id,source_fetch_ms,selector_json,page_json
		FROM novel_go_catalog_snapshot WHERE snapshot_id=? AND actor_id=? AND platform=?`, id, actor, platform).
		Scan(&cancelled, &event, &trace, &fetch, &selector, &page)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &failure{404, "CATALOG_NOT_FOUND", false}
	}
	if err != nil {
		return nil, err
	}
	var selected novelCatalogSelector
	if err = json.Unmarshal(selector, &selected); err != nil {
		return nil, err
	}

	// カードを到着順で読み、未到着の項目は集計だけに含める。
	rows, err := tx.QueryContext(ctx, `SELECT i.item_id,i.source_json,i.arrival_sequence,i.cached,
		r.state,r.result_json,r.error_code FROM novel_go_catalog_item i JOIN novel_go_catalog_result r ON r.cache_key=i.cache_key
		WHERE i.snapshot_id=? ORDER BY i.arrival_sequence,i.source_position`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []map[string]any{}
	var total, ready, failed int
	for rows.Next() {
		var source, result []byte
		var arrival int64
		var item, state, code string
		var cached bool
		if err = rows.Scan(&item, &source, &arrival, &cached, &state, &result, &code); err != nil {
			return nil, err
		}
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
		if err = json.Unmarshal(source, &card); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(result, &translations); err != nil {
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
	if err = rows.Err(); err != nil {
		return nil, err
	}

	// 全ての行を読み終えた後にだけ、取消を優先して集計上の状態を確定する。
	state := "RUNNING"
	switch {
	case cancelled:
		state = "CANCELLED"
	case ready == total:
		state = "SUCCEEDED"
	case ready+failed == total:
		state = "PARTIAL"
	}
	return map[string]any{"snapshotId": id, "eventSequence": event, "state": state, "total": total, "ready": ready,
		"failed": failed, "items": items, "selector": selector, "pageInfo": page, "traceId": trace, "sourceFetchMs": fetch}, nil
}

// expireNovelCatalog は停止した worker を見つけ、閲覧から外部翻訳を再起動せずに再試行可能な状態にする。
func (n *nativeNovel) expireNovelCatalog(ctx context.Context, actor int64, platform, snapshot string) error {
	rows, err := n.db.QueryContext(ctx, `SELECT r.cache_key,r.state,r.lease_until FROM novel_go_catalog_result r
		JOIN novel_go_catalog_item i ON i.cache_key=r.cache_key JOIN novel_go_catalog_snapshot s ON s.snapshot_id=i.snapshot_id
		WHERE s.snapshot_id=? AND s.actor_id=? AND s.platform=? AND s.cancelled=FALSE AND r.state IN ('PENDING','RUNNING') AND r.lease_until<=?
		ORDER BY r.cache_key`, snapshot, actor, platform, time.Now().UnixMilli())
	if err != nil {
		return err
	}
	type expiredWork struct {
		key, state string
		lease      int64
	}
	var expired []expiredWork
	for rows.Next() {
		var work expiredWork
		if err = rows.Scan(&work.key, &work.state, &work.lease); err != nil {
			rows.Close()
			return err
		}
		expired = append(expired, work)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}

	// 読み取りカーソルを閉じてから候補を更新する。各候補で状態とリースを再確認する。
	for _, work := range expired {
		if err = n.expireNovelCatalogWork(ctx, work.key, work.state, work.lease); err != nil {
			return err
		}
	}
	return nil
}

// expireNovelCatalogWork は期限が切れた試行だけに失敗イベントを発行する。
func (n *nativeNovel) expireNovelCatalogWork(ctx context.Context, key, state string, lease int64) error {
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// 実行前の期限切れと実行中の中断を区別し、検索時と同じ状態の行にだけ適用する。
	code := "CATALOG_QUEUE_INTERRUPTED"
	if state == "RUNNING" {
		code = "CATALOG_EXECUTION_INTERRUPTED"
	}
	change, err := tx.ExecContext(ctx, `UPDATE novel_go_catalog_result SET state='FAILED',lease_until=0,error_code=?
		WHERE cache_key=? AND state=? AND lease_until=?`, code, key, state, lease)
	if err != nil {
		return err
	}
	count, err := change.RowsAffected()
	if err != nil || count == 0 {
		return err
	}
	if err = publishNovelCatalog(ctx, tx, key, false); err != nil {
		return err
	}
	return tx.Commit()
}

// publishNovelCatalog は snapshot 行を共通順序でロックし、単一テーブル UPDATE で TiDB 互換の順序を保つ。
func publishNovelCatalog(ctx context.Context, tx *sql.Tx, key string, retry bool) error {
	rows, err := tx.QueryContext(ctx, `SELECT s.snapshot_id,s.event_sequence FROM novel_go_catalog_snapshot s
		JOIN novel_go_catalog_item i ON i.snapshot_id=s.snapshot_id
		WHERE i.cache_key=? AND s.cancelled=FALSE ORDER BY s.snapshot_id FOR UPDATE`, key)
	if err != nil {
		return err
	}

	// ロックした行を取り出して結果集合を閉じてから、同じトランザクションで各到着順を更新する。
	type arrival struct {
		id  string
		seq int64
	}
	var snapshots []arrival
	for rows.Next() {
		var next arrival
		if err = rows.Scan(&next.id, &next.seq); err != nil {
			rows.Close()
			return err
		}
		snapshots = append(snapshots, next)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}

	// 再試行はそのカードの到着順を外す。完了なら新しい順番を割り当て、全体の変更番号も進める。
	for _, snapshot := range snapshots {
		sequence := snapshot.seq + 1
		arrived := sequence
		if retry {
			arrived = 0
		}
		if _, err = tx.ExecContext(ctx, `UPDATE novel_go_catalog_item SET arrival_sequence=? WHERE snapshot_id=? AND cache_key=?`, arrived, snapshot.id, key); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE novel_go_catalog_snapshot SET event_sequence=? WHERE snapshot_id=?`, sequence, snapshot.id); err != nil {
			return err
		}
	}
	return nil
}
