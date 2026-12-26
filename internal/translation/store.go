// Package translation は翻訳の実行状態、辞書、永続化契約を所有する。
package translation

import (
	"context"
	"errors"
)

// Job は原文・条件・実行権と、すでに確定した訳文を保持する。
type Job struct {
	Key             string
	Shared          string
	ID              string
	SourceKey       string
	Revision        string
	Actor           int64
	Target          string
	GlossaryVersion string
	State           string
	Fence           int64
	Lease           int64
	Event           int64
	Results         map[string]string
	Errors          map[string]string
}

// Glossary は Spring の言語別辞書応答と同じキーを持つ。
type Glossary struct {
	Version string            `json:"version"`
	Terms   map[string]string `json:"terms"`
	Target  string            `json:"targetLanguage"`
}

var (
	ErrRequestBound    = errors.New("translation request key is bound to another input")
	ErrGlossaryChanged = errors.New("glossary revision changed")
	ErrJobMissing      = errors.New("translation job missing for owner and source")
	ErrJobActive       = errors.New("translation job already running")
)

// Reservation は原文・辞書・翻訳条件を固定した一回分の登録要求。
type Reservation struct {
	RepairID        string
	BatchCount      int
	Actor           int64
	RequestKey      string
	Key             string
	SharedKey       string
	SourceKey       string
	Revision        string
	Target          string
	GlossaryVersion string
	RetryFailed     bool
}

// Store は辞書と翻訳結果の永続化、並行処理と権限の原子操作を提供する。
type Store interface {
	// ReadGlossary は利用者・作品・対象言語に対応する辞書版を返す。
	ReadGlossary(ctx context.Context, work string, actor int64, target string) (Glossary, error)
	// SaveGlossary は期待版の比較と更新を同じ取引に入れる。
	SaveGlossary(ctx context.Context, work string, actor int64, target, expected, version string, body []byte) error
	// Latest はキャッシュ条件を満たす仕事を返す。無ければ nil になる。
	Latest(ctx context.Context, key string) (*Job, error)
	// Reserve は同じ入力の再送を結び、実行権を新規に確保した時だけ起動を要求する。
	Reserve(ctx context.Context, in Reservation) (*Job, bool, error)
	// Begin は現在の実行権が有効な待機仕事を実行中へ進める。
	Begin(ctx context.Context, job Job) bool
	// FinishStep は RUNNING では今のバッチだけ、最終状態では全体を受け取る。
	// 原文の版と実行権を照合し、差分と進捗の両方を同じ取引で確定する。
	FinishStep(ctx context.Context, job Job, state string) bool
	// Owned は本人の仕事だけを読み、有効期限を過ぎた古い試行を確定する。
	Owned(ctx context.Context, sourceKey string, actor int64, id string) (*Job, error)
	// ReadSourceRevision は翻訳開始時の本文 JSON を返す。
	ReadSourceRevision(ctx context.Context, sourceKey, revision string) ([]byte, error)
	// Cancel は同じ試行が待機または実行中の間だけ中止する。
	Cancel(ctx context.Context, job Job) error
}
