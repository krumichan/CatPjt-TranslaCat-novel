package mysqlnarration

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"time"

	"translacat/novel/internal/adapters/mysqlaccount"
	"translacat/novel/internal/narration"
)

// GetPrivate は指定の利用者が所有する資産の試行と保存状態を返す。
func (s Store) GetPrivate(ctx context.Context, actor int64, id string) (narration.Asset, error) {
	asset, err := scanAsset(s.DB.QueryRowContext(ctx, "SELECT "+assetColumns+
		" FROM novel_go_private_asset WHERE identity_hash=? AND actor_id=?", id, actor))
	if errors.Is(err, sql.ErrNoRows) {
		return narration.Asset{}, narration.ErrAssetMissing
	}
	return asset, err
}

// ReservePrivate は provider 呼び出しと PUT の前に排他的試行と耐久消去台帳を確定する。
func (s Store) ReservePrivate(ctx context.Context, actor int64, id string) (narration.Asset, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return narration.Asset{}, err
	}
	defer tx.Rollback()
	if err = mysqlaccount.GuardActor(ctx, tx, actor); err != nil {
		return narration.Asset{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT IGNORE INTO novel_go_private_asset(identity_hash,actor_id,state,attempts,
		lease_until,object_key,checksum_sha256,byte_size,duration_seconds) VALUES(?,?,'MISSING',0,0,'','',0,0)`, id, actor)
	if err != nil {
		return narration.Asset{}, err
	}

	// 利用者と対象行を順に確かめる。他の試行で READY になった行や有効な書き込みを上書きしない。
	asset, err := scanAsset(tx.QueryRowContext(ctx, "SELECT "+assetColumns+
		" FROM novel_go_private_asset WHERE identity_hash=? AND actor_id=? FOR UPDATE", id, actor))
	if err != nil {
		return narration.Asset{}, err
	}
	if asset.State == "READY" {
		return asset, tx.Commit()
	}
	if asset.State == "UPLOADING" && asset.Lease > time.Now().UnixMilli() {
		return narration.Asset{}, narration.ErrAssetBusy
	}

	// 次の試行には専用オブジェクトキーを付ける。書き込みが途中で止まっても、台帳から削除対象を探せる。
	asset.Attempts++
	asset.Key = "novel/audio/v1/" + id + "/" + strconv.Itoa(asset.Attempts) + ".wav"
	asset.Lease = time.Now().Add(narration.AssetLease).UnixMilli()
	asset.State = "UPLOADING"
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_private_asset SET state=?,attempts=?,lease_until=?,object_key=?
		WHERE identity_hash=?`, asset.State, asset.Attempts, asset.Lease, asset.Key, id)
	if err != nil {
		return narration.Asset{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_private_write(object_key,actor_id,delete_after) VALUES(?,?,?)`,
		asset.Key, actor, asset.Lease)
	if err != nil {
		return narration.Asset{}, err
	}
	return asset, tx.Commit()
}

// CommitPrivate は退会とファイル保存を直列化する。
// コールバックが失敗した場合、資産も削除待ち台帳も確定しない。
func (s Store) CommitPrivate(ctx context.Context, write narration.PrivateWrite, put func(context.Context, string) error) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = mysqlaccount.GuardActor(ctx, tx, write.Actor); err != nil {
		return err
	}

	// 利用者をロックした状態で試行番号と残り時間を確認し、予定する書き込みに足りるリースだけを使う。
	var owned string
	err = tx.QueryRowContext(ctx, `SELECT object_key FROM novel_go_private_asset WHERE identity_hash=? AND actor_id=?
		AND state='UPLOADING' AND attempts=? AND lease_until>? FOR UPDATE`, write.Identity, write.Actor, write.Attempt,
		time.Now().Add(16*time.Second).UnixMilli()).Scan(&owned)
	if errors.Is(err, sql.ErrNoRows) {
		return narration.ErrAssetBusy
	}
	if err != nil {
		return err
	}

	// リース内の期限を外部書き込みと読み戻しに適用する。保存された内容が一致するまで DB の状態は確定しない。
	writeCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err = put(writeCtx, owned); err != nil {
		return err
	}

	// 読み戻しが通ったら資産を READY にし、同じ取引で未確定書き込みの削除待ち時刻を解除する。
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_private_asset SET state='READY',lease_until=0,checksum_sha256=?,
		byte_size=?,duration_seconds=? WHERE identity_hash=?`, write.Checksum, write.Bytes, write.Duration, write.Identity)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_private_write SET delete_after=0 WHERE object_key=?`, owned)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// MarkPrivateMissing は読み戻せなかった確認済みの試行だけを失効させる。
func (s Store) MarkPrivateMissing(ctx context.Context, actor int64, id string, attempt int) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE novel_go_private_asset SET state='MISSING'
		WHERE identity_hash=? AND actor_id=? AND state='READY' AND attempts=?`, id, actor, attempt)
	return err
}

// AbortPrivate は PUT 前に失敗した試行を解放する。障害時は既存リースと削除期限に回収を任せる。
func (s Store) AbortPrivate(ctx context.Context, id string, asset narration.Asset) {
	_, _ = s.DB.ExecContext(ctx, `UPDATE novel_go_private_asset SET state='MISSING' WHERE identity_hash=? AND attempts=?`, id, asset.Attempts)
	_, _ = s.DB.ExecContext(ctx, `UPDATE novel_go_private_write SET delete_after=0 WHERE object_key=?`, asset.Key)
}

// LinkPrivate は削除後の公開を防ぎ、元の回・区間・翻訳 cache key を資産に結び付ける。
func (s Store) LinkPrivate(ctx context.Context, link narration.PrivateLink) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = mysqlaccount.GuardActor(ctx, tx, link.Actor); err != nil {
		return err
	}

	// アカウント削除の確認後、どの版、区間、言語、分割番号の音声かを同じ取引で関連付ける。
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_private_link(source_key,revision,actor_id,segment_id,language,
		part_index,identity_hash,translation_key) VALUES(?,?,?,?,?,?,?,?)
		ON DUPLICATE KEY UPDATE identity_hash=?,translation_key=?`, link.SourceKey, link.Revision,
		link.Actor, link.Segment, link.Language, link.Index, link.Identity, link.Translation, link.Identity, link.Translation)
	if err != nil {
		return err
	}
	return tx.Commit()
}
