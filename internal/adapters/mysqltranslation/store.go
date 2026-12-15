// Package mysqltranslation は翻訳の行、ロックとトランザクションを MySQL に結び付ける。
package mysqltranslation

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"translacat/novel/internal/identifier"
	"translacat/novel/internal/translation"
)

// jobLease は直列呼び出しの上限と待機枠を見込み、長い回でも有限の期限を設ける。
func jobLease(batches int) time.Duration {
	// 依存先は一要求 20 秒、短い回は従来どおり 2 分。画面の最大監視期限は 10 分。
	return min(10*time.Minute, max(2*time.Minute, time.Duration(batches+1)*20*time.Second))
}

// Store は所有者隔離のため、他の仕事と同じ退会フェンスを利用する。
type Store struct {
	db        *sql.DB
	lockActor func(context.Context, *sql.Tx, int64) error
}

// New は既存スキーマと退会のロックを共有する翻訳アダプターを作成する。
func New(db *sql.DB, lockActor func(context.Context, *sql.Tx, int64) error) *Store {
	return &Store{db: db, lockActor: lockActor}
}

var _ translation.Store = (*Store)(nil)

const jobColumns = "cache_key,shared_key,job_id,source_key,revision,actor_id,target_language,glossary_version,state,fence,lease_until,event_sequence,results_json,errors_json"

// scanJob は一件の翻訳行を復元する。行が無い場合は Scan のエラーを返し、
// 結果か失敗情報の JSON が壊れている場合は不完全なスナップショットを返さない。
func scanJob(row *sql.Row) (*translation.Job, error) {
	job := translation.Job{}
	var results, jobErrors []byte
	err := row.Scan(&job.Key, &job.Shared, &job.ID, &job.SourceKey, &job.Revision, &job.Actor,
		&job.Target, &job.GlossaryVersion, &job.State, &job.Fence, &job.Lease, &job.Event, &results, &jobErrors)
	if err != nil {
		return nil, err
	}

	// DB 行の列を取り出した後、成功結果と失敗の両方が復元できることを確認する。
	if json.Unmarshal(results, &job.Results) != nil ||
		json.Unmarshal(jobErrors, &job.Errors) != nil ||
		job.Results == nil ||
		job.Errors == nil {
		return nil, fmt.Errorf("invalid translation row")
	}
	return &job, nil
}

// ReadGlossary は作品・利用者・対象言語に対応する辞書版と語彙を返す。
// 登録がなければ空の辞書版を返し、読み取り失敗や壊れた語彙はエラーとして区別する。
func (s *Store) ReadGlossary(ctx context.Context, work string, actor int64, target string) (translation.Glossary, error) {
	out := translation.Glossary{Version: "empty-v1", Terms: map[string]string{}, Target: target}
	var raw []byte
	err := s.db.QueryRowContext(ctx, `SELECT glossary_version,terms_json FROM novel_go_glossary
		WHERE work_key=? AND actor_id=? AND target_language=?`, work, actor, target).Scan(&out.Version, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return translation.Glossary{}, err
	}

	// 見つかった行だけ復号する。無効な語彙を空の辞書として使い、別のキャッシュを選ばないようにする。
	if err := json.Unmarshal(raw, &out.Terms); err != nil || out.Terms == nil {
		return translation.Glossary{}, fmt.Errorf("invalid glossary row")
	}
	return out, nil
}

// SaveGlossary は actor、言語、版を同じ行ロックで確認し、成功時だけ確定する。
func (s *Store) SaveGlossary(ctx context.Context, work string, actor int64, target, expected, version string, body []byte) error {
	// 退会フェンスと辞書を同じ取引で確認し、辞書の未登録と並行保存を一行に直列化する。
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = s.lockActor(ctx, tx, actor); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_glossary(work_key,actor_id,target_language,glossary_version,terms_json)
		VALUES(?,?,?,'empty-v1','{}') ON DUPLICATE KEY UPDATE glossary_version=glossary_version`, work, actor, target)
	if err != nil {
		return err
	}
	var current string
	err = tx.QueryRowContext(ctx, `SELECT glossary_version FROM novel_go_glossary
		WHERE work_key=? AND actor_id=? AND target_language=? FOR UPDATE`, work, actor, target).Scan(&current)
	if err != nil {
		return err
	}
	if current != expected {
		return translation.ErrGlossaryChanged
	}
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_glossary SET glossary_version=?,terms_json=?
		WHERE work_key=? AND actor_id=? AND target_language=?`, version, body, work, actor, target)
	if err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return nil
}

// Latest は利用者・原文・対象言語・辞書版を含む翻訳キャッシュの該当行を返す。
// 該当行がなければ nil と nil を返し、DB からの読み取りに失敗した場合は元のエラーを返す。
func (s *Store) Latest(ctx context.Context, key string) (*translation.Job, error) {
	job, err := scanJob(s.db.QueryRowContext(ctx, "SELECT "+jobColumns+" FROM novel_go_translation WHERE cache_key=?", key))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return job, err
}

// Reserve は一つの actor コマンドに一つの仕事を結び、既完了の共有結果を接続する。
func (s *Store) Reserve(ctx context.Context, in translation.Reservation) (*translation.Job, bool, error) {
	key, shared, actor := in.Key, in.SharedKey, in.Actor
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	if err = s.lockActor(ctx, tx, actor); err != nil {
		return nil, false, err
	}
	// actor の削除フェンスを確認してから、要求キーを入力のキャッシュキーへ固定する。異なる入力の再送は競合になる。
	res, err := tx.ExecContext(ctx, `INSERT IGNORE INTO novel_go_idempotency(actor_id,request_key,cache_key)
		VALUES(?,?,?)`, actor, in.RequestKey, key)
	if err != nil {
		return nil, false, err
	}
	added, err := res.RowsAffected()
	if err != nil {
		return nil, false, err
	}
	var bound string
	err = tx.QueryRowContext(ctx, `SELECT cache_key FROM novel_go_idempotency
		WHERE actor_id=? AND request_key=? FOR UPDATE`, actor, in.RequestKey).Scan(&bound)
	if err != nil {
		return nil, false, err
	}
	if bound != key {
		return nil, false, translation.ErrRequestBound
	}

	// キャッシュは確定済みの同一入力のみを再利用する。明示的再試行は既存仕事を更新する。
	newID := identifier.NewID()
	state := "QUEUED"
	results := []byte("{}")
	err = tx.QueryRowContext(ctx, `SELECT results_json FROM novel_go_translation WHERE shared_key=?
		AND state='SUCCEEDED' ORDER BY job_id LIMIT 1`, shared).Scan(&results)
	if err == nil {
		state = "SUCCEEDED"
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, false, err
	}
	lease := time.Now().Add(jobLease(in.BatchCount)).UnixMilli()
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_translation(`+jobColumns+`)
		VALUES(?,?,?,?,?,?,?,?,?,1,?,1,?,'{}') ON DUPLICATE KEY UPDATE cache_key=cache_key`,
		key, shared, newID, in.SourceKey, in.Revision, actor, in.Target, in.GlossaryVersion, state, lease, results)
	if err != nil {
		return nil, false, err
	}
	query := "SELECT " + jobColumns + " FROM novel_go_translation WHERE cache_key=? FOR UPDATE"
	job, err := scanJob(tx.QueryRowContext(ctx, query, key))
	if err != nil {
		return nil, false, err
	}
	// 新規の待機行か、明示再試行で所有権を更新できた行だけを起動する。古い実行は fence で分離する。
	enqueue := job.ID == newID && job.State == "QUEUED"
	if in.RepairID != "" && job.ID != in.RepairID {
		return nil, false, translation.ErrJobMissing
	}
	active := job.State == "RUNNING" || job.State == "QUEUED"
	expired := active && job.Lease <= time.Now().UnixMilli()
	// 実行中の別要求に対してはキーの登録ごと戻し、完了後の再送を許可する。
	if added == 1 && in.RetryFailed && !enqueue && active && !expired {
		return nil, false, translation.ErrJobActive
	}
	if added == 1 && in.RetryFailed && (expired || job.State == "FAILED" || job.State == "PARTIAL" || job.State == "CANCELLED") {
		_, err = tx.ExecContext(ctx, `UPDATE novel_go_translation SET state='QUEUED',fence=fence+1,lease_until=?,
			event_sequence=event_sequence+1 WHERE cache_key=?`, lease, key)
		if err != nil {
			return nil, false, err
		}
		job, err = scanJob(tx.QueryRowContext(ctx, query, key))
		if err != nil {
			return nil, false, err
		}
		enqueue = true
	}
	if err = tx.Commit(); err != nil {
		return nil, false, err
	}
	return job, enqueue, nil
}

// Begin は同じ実行権を持つ待機中の仕事だけを RUNNING にする。
func (s *Store) Begin(ctx context.Context, job translation.Job) bool {
	res, err := s.db.ExecContext(ctx, `UPDATE novel_go_translation SET state='RUNNING',event_sequence=event_sequence+1
		WHERE cache_key=? AND fence=? AND state='QUEUED'`, job.Key, job.Fence)
	if err != nil {
		return false
	}
	count, err := res.RowsAffected()
	if err != nil || count != 1 {
		return false
	}
	return true
}

// FinishStep は取消・回の改版・後続 lease と競合した結果を書き込まない。
func (s *Store) FinishStep(ctx context.Context, job translation.Job, state string) bool {
	results, _ := json.Marshal(job.Results)
	jobErrors, _ := json.Marshal(job.Errors)

	// 版と書き込み番号の条件も更新に含め、取消や別の試行の確定と前後しても旧結果を公開しない。
	res, err := s.db.ExecContext(ctx, `UPDATE novel_go_translation SET state=?,results_json=?,errors_json=?,
		event_sequence=event_sequence+1 WHERE cache_key=? AND fence=? AND state='RUNNING'
		AND EXISTS(SELECT 1 FROM novel_go_source_current WHERE source_key=? AND revision=?)`,
		state, results, jobErrors, job.Key, job.Fence, job.SourceKey, job.Revision)
	if err != nil {
		return false
	}
	count, err := res.RowsAffected()
	return err == nil && count == 1
}

// Owned は URL、仕事 ID、JWT の actor が全て一致した場合だけ結果を取得する。
func (s *Store) Owned(ctx context.Context, sourceKey string, actor int64, id string) (*translation.Job, error) {
	job, err := scanJob(s.db.QueryRowContext(ctx, "SELECT "+jobColumns+
		" FROM novel_go_translation WHERE job_id=? AND source_key=? AND actor_id=?", id, sourceKey, actor))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, translation.ErrJobMissing
	}
	if err != nil {
		return nil, err
	}

	// 期限切れを確認したら同じ試行だけを失敗にする。競合の結果も見えるよう更新後に読み直す。
	if (job.State == "QUEUED" || job.State == "RUNNING") && job.Lease <= time.Now().UnixMilli() {
		_, err = s.db.ExecContext(ctx, `UPDATE novel_go_translation SET state='FAILED',fence=fence+1,event_sequence=event_sequence+1
			WHERE cache_key=? AND fence=? AND state IN ('QUEUED','RUNNING') AND lease_until<=?`, job.Key, job.Fence, time.Now().UnixMilli())
		if err != nil {
			return nil, err
		}
		return scanJob(s.db.QueryRowContext(ctx, "SELECT "+jobColumns+" FROM novel_go_translation WHERE cache_key=?", job.Key))
	}
	return job, nil
}

// ReadSourceRevision はその仕事が使用した版の本文を読み直す。
func (s *Store) ReadSourceRevision(ctx context.Context, sourceKey, revision string) ([]byte, error) {
	var data []byte
	err := s.db.QueryRowContext(ctx, `SELECT source_json FROM novel_go_source_revision WHERE source_key=? AND revision=?`, sourceKey, revision).Scan(&data)
	return data, err
}

// Cancel は確定した結果を残し、並行する新しい試行を取消しない。
func (s *Store) Cancel(ctx context.Context, job translation.Job) error {
	_, err := s.db.ExecContext(ctx, `UPDATE novel_go_translation SET state='CANCELLED',fence=fence+1,event_sequence=event_sequence+1
		WHERE cache_key=? AND fence=? AND state IN ('QUEUED','RUNNING')`, job.Key, job.Fence)
	return err
}
