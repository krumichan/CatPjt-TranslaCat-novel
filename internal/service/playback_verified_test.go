package service

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"translacat/novel/internal/narration"
)

// verifiedObjects は保存したオブジェクトと取得済みのバイト列が共有されないように複製する。
type verifiedObjects struct {
	data       []byte
	puts, gets int
	readErr    error
	corrupt    bool
}

func (s *verifiedObjects) Put(_ context.Context, _ string, data []byte) error {
	s.puts++
	s.data = bytes.Clone(data)
	return nil
}

func (s *verifiedObjects) Get(_ context.Context, _ string) ([]byte, error) {
	s.gets++
	if s.corrupt {
		return []byte("corrupt"), nil
	}
	return bytes.Clone(s.data), s.readErr
}

// verifiedRows は READY への遷移と再生直前の現在行の確認を記録する。
type verifiedRows struct {
	narration.Store
	row                nativeAsset
	marked, checked    int
	writeErr, checkErr error
}

func (s *verifiedRows) MarkReady(_ context.Context, saved narration.PreparedAsset) error {
	s.marked++
	if s.writeErr != nil {
		return s.writeErr
	}
	s.row = nativeAsset{
		Key: "object", State: "READY", Attempts: saved.Attempt, Bytes: saved.Bytes,
		Checksum: saved.Checksum, Duration: saved.Duration,
	}
	return nil
}

func (s *verifiedRows) Get(context.Context, string) (nativeAsset, error) {
	return s.row, nil
}

// GetForPlayback は再生者と対象の組が変わった場合に照会を拒否する。
func (s *verifiedRows) GetForPlayback(_ context.Context, id, sourceKey, revision string, actor int64) (nativeAsset, error) {
	s.checked++
	if actor != 73 || id != "identity" || sourceKey != fixtureEpisode.sourceKey() || revision != "rev1" {
		return nativeAsset{}, errors.New("wrong playback verification")
	}
	return s.row, s.checkErr
}

// verifiedFixture は形式検証を通過した後の保存・読み戻しに使う一件を用意する。
func verifiedFixture() (*nativeNovel, *verifiedObjects, *verifiedRows, narration.PreparedAsset, []byte) {
	objects, rows := &verifiedObjects{}, &verifiedRows{}
	n := &nativeNovel{objects: objects, audioStore: rows}
	data := []byte("validated-audio")
	saved := narration.PreparedAsset{
		Identity: "identity", SourceKey: fixtureEpisode.sourceKey(), Revision: "rev1", Attempt: 3,
		Checksum: hash(string(data)), Bytes: len(data), Duration: 1.25,
	}
	return n, objects, rows, saved, data
}

// TestPlaybackVerifiedUpload は新規保存の PUT/GET が各一回で、次の再生は R2 に戻ることを確認する。
func TestPlaybackVerifiedUpload(t *testing.T) {
	n, objects, rows, saved, data := verifiedFixture()
	proof := &verifiedPlayback{actor: 73}
	if err := n.commitPrepared(t.Context(), saved, "object", data, proof); err != nil {
		t.Fatal(err)
	}

	// 初回は DB の更新と最終照会を省かず、保存時の読み戻しを使う。
	item := part{Identity: saved.Identity}
	row, got, err := n.playbackAfterUpload(t.Context(), fixtureEpisode, 73, "rev1", item, proof)
	if err != nil || !bytes.Equal(got, data) || row.Duration != 1.25 || objects.puts != 1 || objects.gets != 1 ||
		rows.marked != 1 || rows.checked != 1 {
		t.Fatalf("cold: err=%v puts=%d gets=%d marked=%d checked=%d", err, objects.puts, objects.gets, rows.marked, rows.checked)
	}

	// 再接続や別の再生には新規保存時の証明を残さない。
	_, got, err = n.playableAsset(t.Context(), item)
	if err != nil || !bytes.Equal(got, data) || objects.puts != 1 || objects.gets != 2 {
		t.Fatalf("warm: err=%v puts=%d gets=%d", err, objects.puts, objects.gets)
	}
}

// TestPlaybackVerifiedFallback は異なる利用者・版・試行や壊れた読み戻しを配信しない。
func TestPlaybackVerifiedFallback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*verifiedPlayback, *nativeAsset)
	}{
		{"shared caller", func(v *verifiedPlayback, _ *nativeAsset) { v.actor++ }},
		{"different source", func(v *verifiedPlayback, _ *nativeAsset) { v.asset.SourceKey = "other" }},
		{"different revision", func(v *verifiedPlayback, _ *nativeAsset) { v.asset.Revision = "rev2" }},
		{"different identity", func(v *verifiedPlayback, _ *nativeAsset) { v.asset.Identity = "other" }},
		{"new attempt", func(_ *verifiedPlayback, r *nativeAsset) { r.Attempts++ }},
		{"different object", func(_ *verifiedPlayback, r *nativeAsset) { r.Key = "other" }},
		{"different size", func(v *verifiedPlayback, _ *nativeAsset) { v.asset.Bytes++ }},
		{"different checksum", func(v *verifiedPlayback, _ *nativeAsset) { v.asset.Checksum = "other" }},
		{"corrupt readback", func(v *verifiedPlayback, _ *nativeAsset) { v.data[0] ^= 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, objects, rows, saved, data := verifiedFixture()
			proof := &verifiedPlayback{actor: 73}
			if err := n.commitPrepared(t.Context(), saved, "object", data, proof); err != nil {
				t.Fatal(err)
			}

			// 現在のオブジェクトから読み直す。試行番号だけが違う場合も省略は許さない。
			tc.change(proof, &rows.row)
			_, got, err := n.playbackAfterUpload(t.Context(), fixtureEpisode, 73, "rev1", part{Identity: saved.Identity}, proof)
			if err != nil || !bytes.Equal(got, data) || objects.gets != 2 || objects.puts != 1 {
				t.Fatalf("fallback: err=%v puts=%d gets=%d", err, objects.puts, objects.gets)
			}
		})
	}
}

// TestPlaybackVerifiedFailure は保存や DB 再照会の失敗をキャッシュ成功に変えないことを確認する。
func TestPlaybackVerifiedFailure(t *testing.T) {
	for _, name := range []string{"read error", "corrupt", "write conflict", "revision changed", "actor deleted", "missing", "not ready", "DB failure", "fallback error"} {
		t.Run(name, func(t *testing.T) {
			n, objects, rows, saved, data := verifiedFixture()
			proof := &verifiedPlayback{actor: 73}
			unavailable := errors.New("unavailable")
			switch name {
			case "read error":
				objects.readErr = unavailable
			case "corrupt":
				objects.corrupt = true
			case "write conflict":
				rows.writeErr = narration.ErrRevisionChanged
			}

			// 保存に失敗した場合は読み戻し結果を残さない。
			err := n.commitPrepared(t.Context(), saved, "object", data, proof)
			if objects.readErr != nil || objects.corrupt || rows.writeErr != nil {
				if err == nil || proof.data != nil || (rows.writeErr == nil && rows.marked != 0) {
					t.Fatalf("failed save yielded a receipt: err=%v marked=%d", err, rows.marked)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}

			// 保存成功後の版変更・退会・失敗でも、手元のバイト列から成功応答を返さない。
			want := "NOVEL_QWEN_AUDIO_NOT_PREPARED"
			switch name {
			case "revision changed":
				rows.checkErr = narration.ErrRevisionChanged
				want = "SOURCE_REVISION_CHANGED"
			case "actor deleted":
				rows.checkErr = narration.ErrActorDeleted
				want = "ACCOUNT_UNAVAILABLE"
			case "missing":
				rows.checkErr = narration.ErrAssetMissing
			case "not ready":
				rows.row.State = "MISSING"
			case "DB failure":
				rows.checkErr = unavailable
				want = unavailable.Error()
			case "fallback error":
				rows.row.Attempts++
				objects.readErr = unavailable
				want = "NOVEL_AUDIO_STORE_UNAVAILABLE"
			}
			_, got, err := n.playbackAfterUpload(t.Context(), fixtureEpisode, 73, "rev1", part{Identity: saved.Identity}, proof)
			if got != nil || err == nil || err.Error() != want {
				t.Fatalf("expected %s, got %d bytes err=%v", want, len(got), err)
			}
		})
	}
}
