package narration

import "context"

// PrivateWrite は予約した試行と検証後に記録する WAV の属性を指定する。
type PrivateWrite struct {
	Actor    int64
	Identity string
	Attempt  int
	Checksum string
	Bytes    int
	Duration float64
}

// PrivateLink は利用者、原文の版、区間及び翻訳キーと WAV の関係を保持する。
type PrivateLink struct {
	Actor                                            int64
	SourceKey, Revision, Segment, Language, Identity string
	Index                                            int
	Translation                                      any
}

// PrivateStore は利用者だけが参照できる WAV の試行、保存と公開を管理する。
type PrivateStore interface {
	GetPrivate(ctx context.Context, actor int64, id string) (Asset, error)
	ReservePrivate(ctx context.Context, actor int64, id string) (Asset, error)
	MarkPrivateMissing(ctx context.Context, actor int64, id string, attempt int) error
	AbortPrivate(ctx context.Context, id string, asset Asset)
	// CommitPrivate は退会確認と同じ取引中に、期限付きのコンテキストで保存を実行する。
	CommitPrivate(ctx context.Context, write PrivateWrite, put func(context.Context, string) error) error
	LinkPrivate(ctx context.Context, link PrivateLink) error
}
