package service

import (
	"context"
	"errors"
	"net/http"
	"time"

	"translacat/novel/internal/narration"
)

// playbackFlight は一つの明示的な再生要求が後続一件に通知する合成段階。
// ready は GPU 処理の完了のみを表す。保存完了は従来の flight.done と DB で確認する。
type playbackFlight struct {
	segment        string
	batchHead      string
	revision       string
	previous       string
	previousJoined string
	ready          chan struct{}
	stopped        <-chan struct{}
	listeners      int // preparation.mu で保護する所有者の接続数。
}

// readAheadUnavailable は新しい合成を受け付けていない場合だけ返す。
func readAheadUnavailable() error {
	return &failure{http.StatusConflict, "NOVEL_AUDIO_READ_AHEAD_UNAVAILABLE", false}
}

// canOverlap は正常に保存されたか、所有者がまだ待っている有効な先行要求だけを許可する。
func (p *preparation) canOverlap(work *flight) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	select {
	case <-work.done:
		return work.err == nil
	default:
	}

	// 取り消された処理を次の接続や別の利用者の相乗りで延命しない。
	select {
	case <-work.playback.stopped:
		return false
	default:
		return work.playback.listeners > 0
	}
}

// savedPredecessor は現在の共有キーで確定した行を確認し、DB 障害と未保存を分ける。
func (n *nativeNovel) savedPredecessor(ctx context.Context, identity, joined string) (bool, error) {
	row, err := n.audioStore.Get(ctx, identity)
	if joined != "" && (errors.Is(err, narration.ErrAssetMissing) || err == nil && row.State != "READY") {
		row, err = n.audioStore.Get(ctx, joined)
	}
	if errors.Is(err, narration.ErrAssetMissing) {
		return false, nil
	}
	return err == nil && row.State == "READY", err
}

// playbackPredecessor は同時に送った二つの要求が逆順に届いたときだけ登録を短く待つ。
// 前の作業を作ったり、待ち手を増やしたり、合成枠を予約したりしない。
func (n *nativeNovel) playbackPredecessor(ctx context.Context, identity, joined string) (*flight, error) {
	const registrationWindow = 750 * time.Millisecond
	timer := time.NewTimer(registrationWindow)
	defer timer.Stop()

	// 参照と通知先の取得を排他し、DB 照会中に発生した登録も見落とさない。
	p := n.preparer
	first := true
	for {
		p.mu.Lock()
		work, registered := p.pending[identity], p.registered
		p.mu.Unlock()
		if work != nil {
			return work, nil
		}
		if first {
			first = false
			if saved, err := n.savedPredecessor(ctx, identity, joined); err != nil || saved {
				return nil, err
			}
		}

		// 他の要求の登録では待機時間を延長しない。既に完了して消えた作業は DB で再確認する。
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-registered:
		case <-timer.C:
			if saved, err := n.savedPredecessor(ctx, identity, joined); err != nil || saved {
				return nil, err
			}
			return nil, readAheadUnavailable()
		}
	}
}

// awaitPlayback は現在の原文で隣接を検証した二つの区間だけを扱う。
// 先行作業と今回の要求で応答期限を共有し、完了前は同じキーでの再照会に戻す。
func (n *nativeNovel) awaitPlayback(
	ctx context.Context, in *preparationRequest, previous, item part,
) error {
	if !in.poll || in.actor <= 0 {
		return n.waitForReadAheadPredecessor(ctx, previous.Identity)
	}
	in.previous = previous.Identity
	in.previousJoined = previous.joinedKey(in.Revision)
	in.waitUntil = time.Now().Add(playbackWait)

	// すでに受付済みの後続は、先行の再接続中にもその作業だけに戻す。新規受付の条件は迂回しない。
	p := n.preparer
	p.mu.Lock()
	active := p.pending[item.Identity]
	if active != nil && active.owner == in.actor && active.playback != nil &&
		active.playback.segment == item.Segment && active.playback.revision == in.Revision &&
		active.playback.previous == in.previous && active.playback.previousJoined == in.previousJoined {
		in.resume = active
	}
	p.mu.Unlock()
	if in.resume != nil {
		return nil
	}

	wait, cancel := context.WithDeadline(ctx, in.waitUntil)
	defer cancel()
	work, err := n.playbackPredecessor(wait, previous.Identity, in.previousJoined)
	if err != nil || work == nil {
		return err
	}

	// identity に作品・回・声が含まれる。同じ本文の別位置、別の版・所有者は保存完了まで待つ。
	var signal <-chan struct{}
	source := work.playback
	if source != nil && in.actor == work.owner && in.Revision == source.revision &&
		source.segment == previous.Segment && item.Identity != previous.Identity {
		signal = source.ready
	}

	for {
		select {
		case <-wait.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return &failure{http.StatusConflict, "NOVEL_SHARED_TTS_PENDING", true}
		case <-work.done:
			if work.err != nil {
				return readAheadUnavailable()
			}
			return nil
		case <-signal:
			// A → B → C の場合、A が READY になるまでは B の合成通知で C を始めない。
			signal = nil
			if source.previous != "" {
				saved, err := n.savedPredecessor(wait, source.previous, source.previousJoined)
				if err != nil {
					return err
				}
				if !saved {
					continue
				}
			}
			if n.preparer.canOverlap(work) {
				in.overlap = work
				return nil
			}
		}
	}
}
