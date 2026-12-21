package service

import (
	"context"
	"time"
)

// awaitBatchBoundary は現在の一括合成の先頭と、原文から求めた直前の末尾を照合する。
// 待機中は合成枠を取らず、未受付のまま期限に達したら通常の再生要求へ戻す。
func (n *nativeNovel) awaitBatchBoundary(ctx context.Context, in *preparationRequest, previous, item part) error {
	if !in.poll || in.actor <= 0 || in.Attempt != 0 || in.batchHead == "" || previous.Identity == item.Identity {
		return readAheadUnavailable()
	}

	// 受付済みの同じ後続要求だけは、先行グループが解放された後も元の作業に合流する。
	in.previous = previous.Identity
	in.previousJoined = previous.joinedKey(in.Revision)
	in.waitUntil = time.Now().Add(playbackWait)
	p := n.preparer
	p.mu.Lock()
	if active := p.pending[item.Identity]; active != nil && active.owner == in.actor && active.playback != nil {
		a := active.playback
		if a.segment == item.Segment && a.revision == in.Revision && a.batchHead == in.batchHead &&
			a.previous == in.previous && a.previousJoined == in.previousJoined {
			in.resume = active
		}
	}
	p.mu.Unlock()
	if in.resume != nil {
		return nil
	}

	// 登録の順序が逆でも同一グループの末尾だけを待つ。DB の保存済み行だけでは先読みしない。
	wait, cancel := context.WithDeadline(ctx, in.waitUntil)
	defer cancel()
	tail, err := n.playbackPredecessor(wait, in.previous, in.previousJoined)
	if err != nil {
		return err
	}
	head := p.boundaryHead(tail, in, previous)
	if head == nil {
		return readAheadUnavailable()
	}

	// PCM の検証・分割が済んだ時点で次の一組だけを解放する。中断済みの待機は継承しない。
	select {
	case <-wait.Done():
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return readAheadUnavailable()
	case <-head.done:
		if head.err != nil {
			return readAheadUnavailable()
		}
	case <-head.playback.ready:
	}
	if !p.canOverlap(head) || wait.Err() != nil {
		return readAheadUnavailable()
	}
	in.overlap = head
	return nil
}

// boundaryHead は登録時に固定された所有者、版、先頭と末尾を同じロック内で確認する。
func (p *preparation) boundaryHead(tail *flight, in *preparationRequest, previous part) *flight {
	p.mu.Lock()
	defer p.mu.Unlock()
	if tail == nil || len(tail.batch) < 2 || tail.batch[len(tail.batch)-1] != tail ||
		tail.playback == nil || tail.playback.segment != previous.Segment {
		return nil
	}
	head := tail.batch[0]
	if head.owner != in.actor || head.playback == nil || head.playback.revision != in.Revision ||
		head.playback.segment != in.batchHead {
		return nil
	}
	return head
}
