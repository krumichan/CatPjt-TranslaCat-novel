// Package mysqlcatalog は小説カタログの保存、リース及び到着順の制約を実装する。
package mysqlcatalog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"translacat/novel/internal/adapters/mysqlaccount"
	"translacat/novel/internal/catalog"
	"translacat/novel/internal/identifier"
)

// Store は共有の翻訳結果と利用者別スナップショットを同じ DB に保存する。
type Store struct{ DB *sql.DB }

type catalogQueries interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// startBinding は利用者が以前に開始した要求キーを読み、スナップショット ID とセレクターのハッシュを返す。
// 記録がなければ sql.ErrNoRows をそのまま返す。セレクターを比較する処理は呼び出し側が行う。
func startBinding(ctx context.Context, storage catalogQueries, actor int64, key string) (string, string, error) {
	var id, selector string
	err := storage.QueryRowContext(ctx, `SELECT s.snapshot_id,s.selector_hash FROM novel_go_catalog_request r
		JOIN novel_go_catalog_snapshot s ON s.snapshot_id=r.target_key
		WHERE r.actor_id=? AND r.kind='start' AND r.request_key=?`, actor, key).Scan(&id, &selector)
	return id, selector, err
}

// StartBinding は確定済みの開始要求を読み、未登録を呼び出し側へ知らせる。
func (s Store) StartBinding(ctx context.Context, actor int64, key string) (string, string, error) {
	id, selector, err := startBinding(ctx, s.DB, actor, key)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", catalog.ErrBindingMissing
	}
	return id, selector, err
}

// Reserve はカード、辞書版、状態、到着順を一つの actor transaction で固定する。
func (s Store) Reserve(ctx context.Context, input catalog.Reservation, stage func(catalog.Card, map[string]string) catalog.StagedCard) (string, []catalog.Work, error) {
	actor, platform, language := input.Actor, input.Platform, input.Language
	request, selectorHash, selector, page := input.Request, input.SelectorHash, input.Selector, input.Page
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return "", nil, err
	}
	defer tx.Rollback()
	if err = mysqlaccount.GuardActor(ctx, tx, actor); err != nil {
		return "", nil, err
	}

	// actor を確認したロック中に再送を判定し、同じ要求でスナップショットを二重に作らない。
	id, previous, err := startBinding(ctx, tx, actor, request)
	if err == nil {
		if previous != selectorHash {
			return "", nil, catalog.ErrIdempotencyConflict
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
	var work []catalog.Work
	var sequence int64
	for _, card := range page.Cards {
		entry := catalog.Work{Platform: platform, Language: language, Trace: trace, Card: card}
		if language != "ja" {
			var terms []byte
			err = tx.QueryRowContext(ctx, `SELECT terms_json FROM novel_go_glossary WHERE work_key=? AND actor_id=? AND target_language=?`,
				platform+":"+card.ID, actor, language).Scan(&terms)
			if err == nil {
				err = json.Unmarshal(terms, &entry.Terms)
			}
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return "", nil, err
			}
		}
		staged := stage(card, entry.Terms)
		entry.Key = staged.Key
		state := staged.State
		insert, err := tx.ExecContext(ctx, `INSERT IGNORE INTO novel_go_catalog_result(cache_key,state,attempts,lease_until,result_json,error_code)
			VALUES(?,?,0,?,?,'')`, entry.Key, state, staged.Deadline, staged.ResultJSON)
		if err != nil {
			return "", nil, err
		}
		added, err := insert.RowsAffected()
		if err != nil {
			return "", nil, err
		}
		err = tx.QueryRowContext(ctx, `SELECT state FROM novel_go_catalog_result WHERE cache_key=? FOR UPDATE`, entry.Key).Scan(&state)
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
			source_position,arrival_sequence,cached) VALUES(?,?,?,?,?,?,?,?)`, id, card.ID, entry.Key, source,
			staged.TermsJSON, card.Position, arrived, state == "READY" && added == 0)
		if err != nil {
			return "", nil, err
		}
	}

	// カードの到着順とスナップショットの採番を同時に確定し、コミットが成功したものだけを呼び出し側が投入する。
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_catalog_snapshot SET event_sequence=? WHERE snapshot_id=?`, sequence, id)
	if err != nil {
		return "", nil, err
	}
	if err := tx.Commit(); err != nil {
		return "", nil, err
	}
	return id, work, nil
}

// Claim は有効で参照の残る予約だけを RUNNING に進める。
func (s Store) Claim(ctx context.Context, key string, lease, now int64) (bool, error) {
	claim, err := s.DB.ExecContext(ctx, `UPDATE novel_go_catalog_result SET state='RUNNING',attempts=attempts+1,lease_until=?
		WHERE cache_key=? AND state='PENDING' AND lease_until>? AND EXISTS (SELECT 1 FROM novel_go_catalog_item i
		JOIN novel_go_catalog_snapshot s ON s.snapshot_id=i.snapshot_id WHERE i.cache_key=? AND s.cancelled=FALSE)`,
		lease, key, now, key)
	if err != nil {
		return false, err
	}
	count, err := claim.RowsAffected()
	return count == 1, err
}

// Finish は provider 結果と未取消 snapshot の event を同じ transaction に置く。
func (s Store) Finish(ctx context.Context, key string, lease int64, state, code string, result []byte) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// 同じリースの試行だけが結果を確定できる。期限切れや再試行で交代した場合はイベントを出さない。
	updated, err := tx.ExecContext(ctx, `UPDATE novel_go_catalog_result SET state=?,lease_until=0,result_json=?,error_code=?
		WHERE cache_key=? AND state='RUNNING' AND lease_until=?`, state, result, code, key, lease)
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

// Change は cancel を actor 単位に適用し、retry をそのカードの冪等コマンドに制限する。
func (s Store) Change(ctx context.Context, actor int64, platform, id, item, request string) (*catalog.Work, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err = mysqlaccount.GuardActor(ctx, tx, actor); err != nil {
		return nil, err
	}

	// 所有者と対象サイトのスナップショットを確認してから変更する。
	var cancelled bool
	var selector []byte
	work := catalog.Work{Platform: platform}
	err = tx.QueryRowContext(ctx, `SELECT cancelled,selector_json,trace_id FROM novel_go_catalog_snapshot
		WHERE snapshot_id=? AND actor_id=? AND platform=? FOR UPDATE`, id, actor, platform).Scan(&cancelled, &selector, &work.Trace)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, catalog.ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	// 取消はスナップショットだけに反映し、他のスナップショットが参照する共通結果は残す。
	if item == "" {
		_, err = tx.ExecContext(ctx, `UPDATE novel_go_catalog_snapshot SET cancelled=TRUE,event_sequence=event_sequence+1
			WHERE snapshot_id=? AND cancelled=FALSE`, id)
		if err != nil {
			return nil, err
		}
		return nil, tx.Commit()
	}
	if cancelled {
		return nil, catalog.ErrCancelled
	}
	var source, terms []byte
	err = tx.QueryRowContext(ctx, `SELECT cache_key,source_json,terms_json FROM novel_go_catalog_item
		WHERE snapshot_id=? AND item_id=?`, id, item).Scan(&work.Key, &source, &terms)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, catalog.ErrItemNotFound
	}
	if err != nil {
		return nil, err
	}

	// 同じ再試行キーなら同じカードの再送として扱い、別のカードに使われたキーは拒否する。
	var prior string
	err = tx.QueryRowContext(ctx, `SELECT target_key FROM novel_go_catalog_request WHERE actor_id=? AND kind='retry' AND request_key=?`, actor, request).Scan(&prior)
	if err == nil {
		if prior != id+":"+item {
			return nil, catalog.ErrIdempotencyConflict
		}
		return nil, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}

	// 共通結果をロックし、期限と試行回数を確認してから再試行を受理する。
	var state string
	var attempts int
	var lease int64
	err = tx.QueryRowContext(ctx, `SELECT state,attempts,lease_until FROM novel_go_catalog_result WHERE cache_key=? FOR UPDATE`, work.Key).Scan(&state, &attempts, &lease)
	if err != nil {
		return nil, err
	}
	retry := catalog.ShouldRetry(state, lease, time.Now().UnixMilli())
	if retry && attempts >= 3 {
		return nil, catalog.ErrRetryLimit
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_catalog_request(actor_id,kind,request_key,target_key) VALUES(?,'retry',?,?)`, actor, request, id+":"+item)
	if err != nil {
		return nil, err
	}
	if !retry {
		return nil, tx.Commit()
	}

	// 現在の辞書を引き直さず、受理時に保存した元のカード・辞書・言語で再試行を組み立てる。
	var selectValue struct {
		Language string `json:"language"`
	}
	for _, jsonValue := range []struct {
		data   []byte
		output any
	}{{source, &work.Card}, {terms, &work.Terms}, {selector, &selectValue}} {
		if err = json.Unmarshal(jsonValue.data, jsonValue.output); err != nil {
			return nil, err
		}
	}
	work.Language = selectValue.Language
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_catalog_result SET state='PENDING',error_code='',lease_until=? WHERE cache_key=?`,
		time.Now().Add(catalog.QueueWindow).UnixMilli(), work.Key)
	if err != nil {
		return nil, err
	}
	err = publishNovelCatalog(ctx, tx, work.Key, true)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}

	// コミットの成功後にだけ外部処理へ渡し、保存に失敗した再試行を実行しない。
	return &work, nil
}

// ReadSnapshot は利用者とサイトを照合し、同じ読み取り時点のカードを到着順に返す。
func (s Store) ReadSnapshot(ctx context.Context, actor int64, platform, id string) (catalog.Snapshot, error) {
	// 期限切れ処理の後は読み取りを固定し、ヘッダーとカードを同じ DB スナップショットから作る。
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return catalog.Snapshot{}, err
	}
	defer tx.Rollback()

	// カードを照会する前に利用者・サイト・スナップショット ID が合うことを確認する。
	var snapshot catalog.Snapshot
	err = tx.QueryRowContext(ctx, `SELECT cancelled,event_sequence,trace_id,source_fetch_ms,selector_json,page_json
		FROM novel_go_catalog_snapshot WHERE snapshot_id=? AND actor_id=? AND platform=?`, id, actor, platform).
		Scan(&snapshot.Cancelled, &snapshot.Event, &snapshot.Trace, &snapshot.SourceFetchMS, &snapshot.Selector, &snapshot.Page)
	if errors.Is(err, sql.ErrNoRows) {
		return catalog.Snapshot{}, catalog.ErrNotFound
	}
	if err != nil {
		return catalog.Snapshot{}, err
	}

	// カードを到着順で読み、未到着の項目は集計だけに含める。
	rows, err := tx.QueryContext(ctx, `SELECT i.item_id,i.source_json,i.arrival_sequence,i.cached,
		r.state,r.result_json,r.error_code FROM novel_go_catalog_item i JOIN novel_go_catalog_result r ON r.cache_key=i.cache_key
		WHERE i.snapshot_id=? ORDER BY i.arrival_sequence,i.source_position`, id)
	if err != nil {
		return catalog.Snapshot{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var item catalog.SnapshotItem
		if err := rows.Scan(&item.ID, &item.Source, &item.Arrival, &item.Cached,
			&item.State, &item.Result, &item.ErrorCode); err != nil {
			return catalog.Snapshot{}, err
		}
		snapshot.Items = append(snapshot.Items, item)
	}
	if err := rows.Err(); err != nil {
		return catalog.Snapshot{}, err
	}
	return snapshot, nil
}

// Expire は停止した worker を見つけ、閲覧から外部翻訳を再起動せずに再試行可能な状態にする。
func (s Store) Expire(ctx context.Context, actor int64, platform, snapshot string) error {
	rows, err := s.DB.QueryContext(ctx, `SELECT r.cache_key,r.state,r.lease_until FROM novel_go_catalog_result r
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
		if err = s.expireWork(ctx, work.key, work.state, work.lease); err != nil {
			return err
		}
	}
	return nil
}

// expireWork は期限が切れた試行だけに失敗イベントを発行する。
func (s Store) expireWork(ctx context.Context, key, state string, lease int64) error {
	tx, err := s.DB.BeginTx(ctx, nil)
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
