package narration

import (
	"context"
	"errors"
	"time"
)

// AssetLease は試行が READY を確定するまでに与える保存期限。
const AssetLease = 60 * time.Second

// Asset は資産の状態と、特定の保存試行で確認したオブジェクトの属性を保持する。
type Asset struct {
	State    string
	Attempts int
	Lease    int64
	Key      string
	Checksum string
	Bytes    int
	Duration float64
}

var (
	// ErrAssetMissing は要求した音声または公開に必要な試行が存在しないことを示す。
	ErrAssetMissing = errors.New("novel narration asset missing")
	// ErrAssetBusy は同じキーを他の試行が書き込んでいることを示す。
	ErrAssetBusy = errors.New("novel narration asset busy")
	// ErrActorDeleted は保存中に再生者が退会したことを示す。
	ErrActorDeleted = errors.New("novel narration actor deleted")
	// ErrRevisionChanged は書き込み対象の版または試行が変わったことを示す。
	ErrRevisionChanged = errors.New("novel narration revision changed")
)

// PreparedAsset は永続オブジェクトの検証情報と、確定に必要な現在版・試行を指定する。
type PreparedAsset struct {
	Identity, SourceKey, Revision, Checksum string
	Attempt, Bytes                          int
	Duration                                float64
}

// Store は共有音声の予約、検証後の確定、欠損と公開を管理する。
type Store interface {
	Get(ctx context.Context, key string) (Asset, error)
	GetForPlayback(ctx context.Context, id, sourceKey, revision string, actor int64) (Asset, error)
	ReadyIdentities(ctx context.Context, identities []string) (map[string]bool, error)
	Reserve(ctx context.Context, key string) (Asset, error)
	MarkReady(ctx context.Context, prepared PreparedAsset) error
	MarkMissing(ctx context.Context, id string, attempt int) error
	Published(ctx context.Context, sourceKey, revision, voice string) (bool, error)
	Publish(ctx context.Context, sourceKey, revision, voice string, checked map[string]int) (bool, error)
}
