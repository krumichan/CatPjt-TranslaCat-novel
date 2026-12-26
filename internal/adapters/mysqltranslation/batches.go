package mysqltranslation

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
	"translacat/novel/internal/translation"
)

// loadJob は同じスナップショットから親と差分を読む。統合と競合しても一部の結果だけを失わない。
func (s *Store) loadJob(ctx context.Context, query string, args ...any) (*translation.Job, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// 読み取りのみ。既存の予約トランザクションでは readJob を直接使う。
	return readJob(ctx, tx, false, query, args...)
}

// readJob は親行の確定済み結果に今回までの差分を順に反映する。
// 再予約では親をロックした後の最新行を使い、取消と期限切れでも部分結果を維持する。
func readJob(ctx context.Context, tx *sql.Tx, locked bool, query string, args ...any) (*translation.Job, error) {
	job, err := scanJob(tx.QueryRowContext(ctx, query, args...))
	if err != nil || job.State == "SUCCEEDED" || job.Event == 1 {
		return job, err
	}

	// 予約前に別のスナップショットを読んでいる場合も、親と同じロック読み取りで揃える。
	statement := `SELECT results_json,errors_json FROM novel_go_translation_batch
		WHERE cache_key=? AND event_sequence<=? ORDER BY event_sequence`
	if locked {
		statement += " FOR UPDATE"
	}
	rows, err := tx.QueryContext(ctx, statement, job.Key, job.Event)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var success, failed []byte
		if err = rows.Scan(&success, &failed); err != nil {
			return nil, err
		}
		if err = mergeBatch(job, success, failed); err != nil {
			return nil, err
		}
	}
	return job, rows.Err()
}

// mergeBatch は今回成功した区間だけをエラーから外し、未修復の区間を残す。
func mergeBatch(job *translation.Job, success, failed []byte) error {
	var results, failures map[string]string
	if json.Unmarshal(success, &results) != nil || json.Unmarshal(failed, &failures) != nil ||
		results == nil || failures == nil {
		return fmt.Errorf("invalid translation batch")
	}

	// 両方の JSON を検証してから状態を変える。修復済みの結果を後続の読者にも見せる。
	for id, text := range results {
		job.Results[id] = text
		delete(job.Errors, id)
	}
	for id, code := range failures {
		job.Errors[id] = code
	}
	return nil
}

// FinishStep は途中では差分だけを書き、成功・失敗の確定時に一度だけ全体を親へ戻す。
// 親の状態と差分を一緒にコミットするため、途中の DB 障害でも直前の公開結果が残る。
func (s *Store) FinishStep(ctx context.Context, job translation.Job, state string) bool {
	success, err := json.Marshal(job.Results)
	if err != nil {
		return false
	}
	failed, err := json.Marshal(job.Errors)
	if err != nil {
		return false
	}

	// 取消、再予約、退会、原文更新が先行した場合は親を更新できず、差分も追加しない。
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false
	}
	defer tx.Rollback()
	const guard = ` WHERE cache_key=? AND job_id=? AND fence=? AND state='RUNNING' AND lease_until>?
		AND EXISTS(SELECT 1 FROM novel_go_source_current WHERE source_key=? AND revision=?)`
	update := "UPDATE novel_go_translation SET event_sequence=event_sequence+1"
	var params []any
	if state != "RUNNING" {
		update += ",state=?,results_json=?,errors_json=?"
		params = append(params, state, success, failed)
	}
	params = append(params, job.Key, job.ID, job.Fence, time.Now().UnixMilli(), job.SourceKey, job.Revision)
	res, err := tx.ExecContext(ctx, update+guard, params...)
	if err != nil {
		return false
	}
	count, err := res.RowsAffected()
	if err != nil || count != 1 {
		return false
	}

	// ロック中の親の連番を使う。完了時には統合済みの差分を同じ取引で破棄する。
	if state == "RUNNING" {
		_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_translation_batch
			(cache_key,event_sequence,actor_id,results_json,errors_json)
			SELECT cache_key,event_sequence,actor_id,?,? FROM novel_go_translation WHERE cache_key=?`,
			success, failed, job.Key)
	} else {
		_, err = tx.ExecContext(ctx, "DELETE FROM novel_go_translation_batch WHERE cache_key=?", job.Key)
	}
	return err == nil && tx.Commit() == nil
}
