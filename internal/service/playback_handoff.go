package service

import (
	"context"
	"errors"
	"time"
)

// 未配信の後続だけを最大 4 MiB 保持する。満杯時は通常の R2 取得を使う。
const (
	deliverySlots = 64
	deliveryLimit = 64 << 10
	deliveryTTL   = 30 * time.Second
)

type deliverySlot struct {
	proof   *verifiedPlayback
	expires time.Time
	timer   *time.Timer
}

// keepFollower は完了通知の直前に p.mu を保持して呼ぶ。先頭や待機者に直接渡す結果は残さない。
func (p *preparation) keepFollower(work *flight) {
	proof := work.result.verified
	if work.err != nil || work.waiters != 0 || work.result.batchPosition < 2 ||
		proof == nil || !proof.joined || work.owner <= 0 || work.owner != proof.actor ||
		len(proof.data) == 0 || len(proof.data) > deliveryLimit || len(p.delivery) >= deliverySlots {
		return
	}

	// 完了後に要求が来なくても期限で解放する。終了したタイマーは後の同じキーを消さない。
	if p.delivery == nil {
		p.delivery = make(map[string]*deliverySlot)
	}
	key := proof.asset.Identity
	if previous := p.delivery[key]; previous != nil {
		previous.timer.Stop()
	}
	slot := &deliverySlot{proof: proof, expires: time.Now().Add(deliveryTTL)}
	p.delivery[key] = slot
	slot.timer = time.AfterFunc(deliveryTTL, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.delivery[key] == slot {
			delete(p.delivery, key)
		}
	})
}

// takeFollower は同じ利用者の最初の一件だけに渡す。DB 確認や外部 I/O 中はロックを取らない。
func (p *preparation) takeFollower(key string, actor int64) *verifiedPlayback {
	p.mu.Lock()
	defer p.mu.Unlock()
	slot := p.delivery[key]
	if slot == nil || slot.proof.actor != actor {
		return nil
	}

	delete(p.delivery, key)
	slot.timer.Stop()
	if !time.Now().Before(slot.expires) {
		return nil
	}
	return slot.proof
}

// listenerAsset は再生要求でのみ未配信の結合結果を確認する。DB と R2 の障害は未生成に変換しない。
func (n *nativeNovel) listenerAsset(ctx context.Context, ep episode, actor int64, item part,
	in nativePlayback, timings map[string]any,
) (nativeAsset, []byte, error) {
	if n.preparer == nil || actor <= 0 || item.Index != 0 || in.Attempt == nil || *in.Attempt != 0 {
		return n.playbackAsset(ctx, item, in.Revision)
	}

	// 公開済みの単発版や一時障害を結合版で上書きしない。
	row, data, err := n.playableAsset(ctx, item)
	var missing *failure
	if !errors.As(err, &missing) || missing.code != "NOVEL_QWEN_AUDIO_NOT_PREPARED" {
		return row, data, err
	}

	key := item.joinedKey(in.Revision)
	if proof := n.preparer.takeFollower(key, actor); proof != nil {
		row, data, err = n.playbackAfterUpload(ctx, ep, actor, in.Revision, item, proof)
		if err == nil && len(data) > 0 && &data[0] == &proof.data[0] {
			timings["verifiedFollower"] = true
		}
		return row, data, err
	}
	item.Identity = key
	return n.playableAsset(ctx, item)
}
