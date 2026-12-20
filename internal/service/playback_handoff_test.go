package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"translacat/novel/internal/narration"
)

type followerRows struct {
	*verifiedRows
	joined string
}

// Get は単発版がない状態で結合版の行だけを返す。
func (s *followerRows) Get(ctx context.Context, key string) (nativeAsset, error) {
	if key != s.joined {
		return nativeAsset{}, narration.ErrAssetMissing
	}
	return s.verifiedRows.Get(ctx, key)
}

// GetForPlayback は現在の版と所有者の検証が実行されたことを確認する。
func (s *followerRows) GetForPlayback(ctx context.Context, key, source, revision string, actor int64) (nativeAsset, error) {
	if key != s.joined {
		return nativeAsset{}, errors.New("wrong identity")
	}
	return s.verifiedRows.GetForPlayback(ctx, "identity", source, revision, actor)
}

// TestFollowerDelivery は署名済みの保存確認を一度だけ引き継ぎ、再生権限と保存試行を再確認する。
func TestFollowerDelivery(t *testing.T) {
	for _, name := range []string{"first", "account", "revision", "attempt", "waiter", "head", "failed", "other"} {
		t.Run(name, func(t *testing.T) {
			n, objects, rows, saved, data := verifiedFixture()
			item := part{Identity: "plain", Segment: "b"}
			saved.Identity = item.joinedKey("rev1")
			n.audioStore = &followerRows{rows, saved.Identity}
			n.preparer = &preparation{}
			proof := &verifiedPlayback{actor: 73, joined: true}
			if err := n.commitPrepared(t.Context(), saved, "object", data, proof); err != nil {
				t.Fatal(err)
			}
			work := &flight{owner: 73, done: make(chan struct{}), result: preparedAudio{batchPosition: 2, verified: proof}}
			actor := int64(73)
			switch name {
			case "account":
				rows.checkErr = narration.ErrActorDeleted
			case "revision":
				rows.checkErr = narration.ErrRevisionChanged
			case "attempt":
				rows.row.Attempts++
			case "waiter":
				work.waiters = 1
			case "head":
				work.result.batchPosition = 1
			case "failed":
				work.err = errors.New("failed")
			case "other":
				actor++
			}

			// 完了通知後の最初の要求でも、DB が拒否すれば読み戻し済みの音声を返さない。
			n.preparer.completeFlight(item.Identity, work)
			timings := map[string]any{}
			in := nativePlayback{Revision: "rev1", Attempt: new(int)}
			_, got, err := n.listenerAsset(t.Context(), fixtureEpisode, actor, item, in, timings)
			if rows.checkErr != nil {
				if err == nil || got != nil || rows.checked != 1 || objects.gets != 1 {
					t.Fatal("denial ignored")
				}
				return
			}
			if err != nil || !bytes.Equal(got, data) {
				t.Fatal("invalid response", err)
			}
			if name == "other" && n.preparer.takeFollower(saved.Identity, 73) == nil {
				t.Fatal("consumed by other actor")
			}
			if name != "first" {
				if objects.gets != 2 || timings["verifiedFollower"] != nil {
					t.Fatal("invalid handoff")
				}
				return
			}

			// 保存時の GET 一回で最初の配信を完了し、二回目は通常の GET に戻る。
			if objects.gets != 1 || rows.checked != 1 || timings["verifiedFollower"] != true {
				t.Fatal("extra read or missing check")
			}
			_, _, err = n.listenerAsset(t.Context(), fixtureEpisode, actor, item, in, map[string]any{})
			if err != nil || objects.gets != 2 {
				t.Fatal("handoff was not consumed")
			}
		})
	}
}

// TestFollowerBounds は期限、サイズ、同時要求の上限を仮想時刻で確認する。
func TestFollowerBounds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &preparation{}
		for i := -1; i <= deliverySlots; i++ {
			proof := &verifiedPlayback{joined: true, actor: 73, data: []byte("opus")}
			if i < 0 {
				proof.data = make([]byte, deliveryLimit+1)
			}
			proof.asset.Identity = fmt.Sprint(i)
			work := &flight{owner: 73, done: make(chan struct{}), result: preparedAudio{batchPosition: 2, verified: proof}}
			p.completeFlight(proof.asset.Identity, work)
		}
		if len(p.delivery) != deliverySlots || p.delivery["-1"] != nil || p.delivery[fmt.Sprint(deliverySlots)] != nil {
			t.Fatal("invalid bounds")
		}

		// 複数の同時取得から一つだけ成功し、未配信分は要求がなくても解放される。
		var group sync.WaitGroup
		var hits atomic.Int32
		for range 12 {
			group.Go(func() {
				if p.takeFollower("0", 73) != nil {
					hits.Add(1)
				}
			})
		}
		group.Wait()
		time.Sleep(deliveryTTL + time.Millisecond)
		synctest.Wait()
		if hits.Load() != 1 || len(p.delivery) != 0 {
			t.Fatal("not expired or duplicated")
		}
	})
}
