// Package mysqlnarration は音声資産の準備・公開を MySQL に保存する。
package mysqlnarration

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"time"

	"translacat/novel/internal/narration"
)

// Store は読み取りと公開状態を同じデータベースに保持する。
type Store struct{ DB *sql.DB }

// scanAsset は音声行の状態・リース・保存された検証情報を読み出す。
// 列の並びは呼び出し元の照会と対応する。該当なしや列の読み取り失敗は sql.Row のエラーを返す。
func scanAsset(row *sql.Row) (narration.Asset, error) {
	var out narration.Asset
	err := row.Scan(&out.State, &out.Attempts, &out.Lease, &out.Key, &out.Checksum, &out.Bytes, &out.Duration)
	return out, err
}

// assetColumns は共有・私有音声の照会で共通の列順。
const assetColumns = "state,attempts,lease_until,object_key,checksum_sha256,byte_size,duration_seconds"

// Get は指定された同一 identity に対応する永続予約を返す。
func (s Store) Get(ctx context.Context, key string) (narration.Asset, error) {
	row, err := scanAsset(s.DB.QueryRowContext(ctx, "SELECT "+assetColumns+
		" FROM novel_go_audio_asset WHERE identity_hash=?", key))
	if errors.Is(err, sql.ErrNoRows) {
		return narration.Asset{}, narration.ErrAssetMissing
	}
	return row, err
}

// GetForPlayback は保存直後の再生に限り、同じ読み取り時点で資産・原文版・退会状態を確認する。
// 保存済みの試行が入れ替わっている場合に備えて、現在のオブジェクト情報を返す。
func (s Store) GetForPlayback(ctx context.Context, id, sourceKey, revision string, actor int64) (narration.Asset, error) {
	var row narration.Asset
	var current, deleted bool
	err := s.DB.QueryRowContext(ctx, "SELECT "+assetColumns+`,
        EXISTS(SELECT 1 FROM novel_go_source_current WHERE source_key=? AND revision=?),
        EXISTS(SELECT 1 FROM novel_go_deleted_actor WHERE actor_id=?)
        FROM novel_go_audio_asset WHERE identity_hash=?`, sourceKey, revision, actor, id).Scan(
		&row.State, &row.Attempts, &row.Lease, &row.Key, &row.Checksum, &row.Bytes, &row.Duration,
		&current, &deleted,
	)

	// 別の原文版や退会済みの要求に、合成直後の内容を返さない。
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return narration.Asset{}, narration.ErrAssetMissing
	case err != nil:
		return narration.Asset{}, err
	case deleted:
		return narration.Asset{}, narration.ErrActorDeleted
	case !current:
		return narration.Asset{}, narration.ErrRevisionChanged
	default:
		return row, nil
	}
}

// ReadyIdentities は一度の照会で準備済みの音声キーを返す。
func (s Store) ReadyIdentities(ctx context.Context, identities []string) (map[string]bool, error) {
	args := make([]any, len(identities))
	for i, identity := range identities {
		args[i] = identity
	}

	// 可変文字列はプレースホルダーだけで作り、識別子は SQL と別に渡す。
	rows, err := s.DB.QueryContext(ctx, `SELECT identity_hash FROM novel_go_audio_asset
		WHERE state='READY' AND identity_hash IN (?`+strings.Repeat(",?", len(identities)-1)+")", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	ready := make(map[string]bool, len(identities))
	for rows.Next() {
		var identity string
		if err := rows.Scan(&identity); err != nil {
			return nil, err
		}
		ready[identity] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ready, nil
}

// Reserve は指定された資産を書ける試行を一件確保する。
// READY は再利用し、他の有効な試行があれば再試行できる競合エラー を返す。新しいキーはコミット後に使用する。
func (s Store) Reserve(ctx context.Context, id string) (narration.Asset, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return narration.Asset{}, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT IGNORE INTO novel_go_audio_asset(identity_hash,state,attempts,lease_until,object_key,checksum_sha256,byte_size,duration_seconds)
		VALUES(?,'MISSING',0,0,'','',0,0)`, id)
	if err != nil {
		return narration.Asset{}, err
	}

	// 行を用意した後にロック付きで読み直す。同時に進んだ試行もここで確認してから次の番号を割り当てる。
	row, err := scanAsset(tx.QueryRowContext(ctx, "SELECT "+assetColumns+" FROM novel_go_audio_asset WHERE identity_hash=? FOR UPDATE", id))
	if err != nil {
		return narration.Asset{}, err
	}
	if row.State == "READY" {
		return row, tx.Commit()
	}
	if row.State == "UPLOADING" && row.Lease > time.Now().UnixMilli() {
		return narration.Asset{}, narration.ErrAssetBusy
	}
	// 既存の READY と有効なリースを除いた後、試行ごとのキーを作る。古いアップロードが同じ物理キーを上書きしない。
	row.Attempts++
	row.Key = "novel/audio/v1/" + id + "/" + strconv.Itoa(row.Attempts) + ".ogg"
	row.Lease = time.Now().Add(narration.AssetLease).UnixMilli()
	row.State = "UPLOADING"
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_audio_asset SET state=?,attempts=?,lease_until=?,object_key=?
		WHERE identity_hash=?`, row.State, row.Attempts, row.Lease, row.Key, id)
	if err != nil {
		return narration.Asset{}, err
	}
	return row, tx.Commit()
}

// MarkReady は同じ原文版と書き込み試行が続いている場合だけ資産を確定する。
func (s Store) MarkReady(ctx context.Context, in narration.PreparedAsset) error {
	res, err := s.DB.ExecContext(ctx, `UPDATE novel_go_audio_asset SET state='READY',lease_until=0,
		checksum_sha256=?,byte_size=?,duration_seconds=? WHERE identity_hash=? AND attempts=? AND state='UPLOADING'
		AND EXISTS(SELECT 1 FROM novel_go_source_current WHERE source_key=? AND revision=?)`,
		in.Checksum, in.Bytes, in.Duration, in.Identity, in.Attempt, in.SourceKey, in.Revision)
	if err != nil {
		return err
	}
	count, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return narration.ErrRevisionChanged
	}
	return nil
}

// MarkMissing は確認した試行が READY の場合だけ無効化する。
func (s Store) MarkMissing(ctx context.Context, id string, attempt int) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE novel_go_audio_asset SET state='MISSING'
			WHERE identity_hash=? AND attempts=? AND state='READY'`, id, attempt)
	return err
}

// Published は回・改訂・音声の組に公開記録があるか調べる。
// 記録がなければ false と nil、照会に失敗すれば false とエラーを返す。
func (s Store) Published(ctx context.Context, sourceKey, revision, voice string) (bool, error) {
	var row int
	err := s.DB.QueryRowContext(ctx, `SELECT 1 FROM novel_go_audio_publication WHERE source_key=? AND revision=? AND voice=?`,
		sourceKey, revision, voice).Scan(&row)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// Publish は現在版と各試行を再検証し、対応する音声の公開を確定する。
func (s Store) Publish(ctx context.Context, sourceKey, revision, voice string, checked map[string]int) (bool, error) {
	// 読み取った revision をロックし、検証途中の上書きや欠損を公開フラグに反映しない。
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var latest string
	err = tx.QueryRowContext(ctx, `SELECT revision FROM novel_go_source_current WHERE source_key=? FOR UPDATE`, sourceKey).Scan(&latest)
	if err != nil {
		return false, err
	}
	if latest != revision {
		return false, narration.ErrRevisionChanged
	}

	// 原文の版をロックした後、読み戻したときと同じ試行が READY か確認してから公開行を挿入する。
	for id, attempt := range checked {
		var state string
		err = tx.QueryRowContext(ctx, `SELECT state FROM novel_go_audio_asset WHERE identity_hash=? AND attempts=?`, id, attempt).Scan(&state)
		if errors.Is(err, sql.ErrNoRows) || err == nil && state != "READY" {
			return false, narration.ErrAssetMissing
		}
		if err != nil {
			return false, err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT IGNORE INTO novel_go_audio_publication(source_key,revision,voice) VALUES(?,?,?)`, sourceKey, revision, voice)
	if err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
