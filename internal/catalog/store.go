package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// QueueWindow は予約された翻訳が実行を開始できる期限を表す。
const QueueWindow = 5 * time.Minute

var (
	// ErrBindingMissing は開始要求キーがまだ登録されていないことを示す。
	ErrBindingMissing = errors.New("catalog start binding missing")
	// ErrIdempotencyConflict は要求キーが異なる対象に結び付いていることを示す。
	ErrIdempotencyConflict = errors.New("catalog idempotency conflict")
	// ErrNotFound は対象サイトに利用者のスナップショットが存在しないことを示す。
	ErrNotFound = errors.New("catalog snapshot not found")
	// ErrItemNotFound は該当するカードがそのスナップショットに属さないことを示す。
	ErrItemNotFound = errors.New("catalog item not found")
	// ErrCancelled は取消済みのスナップショットへの再試行を拒否する。
	ErrCancelled = errors.New("catalog snapshot cancelled")
	// ErrRetryLimit は共通結果の試行上限に達したことを示す。
	ErrRetryLimit = errors.New("catalog retry limit")
)

// Work は受理時に固定した翻訳条件をワーカーへ渡す。
type Work struct {
	Key, Platform, Language, Trace string
	Card                           Card
	Terms                          map[string]string
}

// Reservation は取得済みのカード一覧と、利用者に束縛された開始条件を保持する。
type Reservation struct {
	Actor                                     int64
	Platform, Request, SelectorHash, Language string
	Selector                                  []byte
	Page                                      Page
}

// StagedCard は保存するカードの共有キー、辞書及び初期状態を保持する。
type StagedCard struct {
	Key, State            string
	TermsJSON, ResultJSON []byte
	Deadline              int64
}

// Snapshot は同じ読み取り時点のヘッダーとカードを保持する。
type Snapshot struct {
	Cancelled            bool
	Event, SourceFetchMS int64
	Trace                string
	Selector, Page       json.RawMessage
	Items                []SnapshotItem
}

// SnapshotItem は表示順と公開状態を決めるために必要な一件分の結果を保持する。
type SnapshotItem struct {
	ID, State, ErrorCode string
	Source, Result       []byte
	Arrival              int64
	Cached               bool
}

// ShouldRetry は今回の要求で、失敗した結果か期限を過ぎた試行を再試行できるか判定する。
func ShouldRetry(state string, lease, now int64) bool {
	return state == "FAILED" || (state == "RUNNING" || state == "PENDING") && lease <= now
}

// Store は開始、結果確定、再試行及びスナップショット整合性の保存境界を定める。
type Store interface {
	StartBinding(ctx context.Context, actor int64, key string) (id, selector string, err error)
	// Reserve は取引中に読み取った辞書を準備関数に渡し、コミット済みの作業だけを返す。
	Reserve(ctx context.Context, input Reservation, stage func(Card, map[string]string) StagedCard) (string, []Work, error)
	Claim(ctx context.Context, key string, lease, now int64) (bool, error)
	Finish(ctx context.Context, key string, lease int64, state, code string, result []byte) error
	Change(ctx context.Context, actor int64, platform, id, item, request string) (*Work, error)
	ReadSnapshot(ctx context.Context, actor int64, platform, id string) (Snapshot, error)
	Expire(ctx context.Context, actor int64, platform, snapshot string) error
}
