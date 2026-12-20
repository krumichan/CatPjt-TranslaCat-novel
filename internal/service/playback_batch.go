package service

import (
	"context"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"translacat/novel/internal/narration"
)

const (
	maxPlaybackBatch    = 8
	targetBatchRunes    = 90
	readAheadBatchRunes = 100
	maxBatchRunes       = 125
)

// joinedKey は文脈を伴う音声を、旧単独音声や同じ本文の別の出現位置と分離する。
func (item part) joinedKey(revision string) string {
	return hash(strings.Join([]string{"novel-joined-v1", item.Identity, revision, item.Segment}, "|"))
}

// validBatchHint は明示的な原文再生でのみ候補 ID を許す。本文はこの入力から組み立てない。
func (in nativePlayback) validBatchHint() bool {
	if len(in.BatchNext) == 0 {
		return true
	}
	if len(in.BatchNext) >= maxPlaybackBatch || in.Attempt == nil || in.Index != 0 ||
		in.Language != "ja" || !narration.SharedVoice(in.Voice) {
		return false
	}

	seen := map[string]bool{in.Segment: true}
	for _, id := range in.BatchNext {
		if !routeID.MatchString(id) || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

// speechLine は発声内容のない記号列と区切りを含む本文を一括合成から除く。
func speechLine(text string) bool {
	spoken := false
	for _, r := range text {
		if r == '\n' || r == '\r' || r == 0x85 || r == 0x2028 || r == 0x2029 {
			return false
		}
		spoken = spoken || unicode.IsLetter(r) || unicode.IsNumber(r)
	}
	return spoken
}

// playbackCandidates は確認済みの版から連続する未保存の単一パートだけを選ぶ。
// 先頭一件のみなら既存経路へ戻す。既存音声、同文、複数パートや文字数の境界を越えない。
func playbackCandidates(ep episode, in preparationRequest, parts []part) []part {
	if in.actor <= 0 || !in.poll || in.Attempt != 0 || len(in.batchNext) == 0 ||
		len(in.batchNext) >= maxPlaybackBatch || !narration.SharedVoice(in.Voice) {
		return nil
	}

	// 直前の音声を確認した先行準備では、短い区間が連続しないように目標だけを伸ばす。
	target := targetBatchRunes
	if in.previous != "" {
		target = readAheadBatchRunes
	}

	seen := make(map[string]bool, maxPlaybackBatch)
	length := 0
	for i, item := range parts {
		if i > len(in.batchNext) || i > 0 && item.Segment != in.batchNext[i-1] {
			return parts[:i]
		}

		// 不正なパートや同一本文は独立した新規ジョブとして送らない。
		before := length
		length += utf8.RuneCountInString(item.Text)
		if item.Ready || item.joinedReady || item.Index != 0 || i+1 < len(parts) && parts[i+1].Segment == item.Segment ||
			length+i > maxBatchRunes || !speechLine(item.Text) || seen[item.Identity] || !validPart(ep, in.Voice, item) {
			return parts[:i]
		}
		seen[item.Identity] = true

		// 上限には改行も含める。目標との距離は追加する改行を除き、原文だけで比較する。
		if length >= target {
			if i > 0 && target-before <= length-target {
				return parts[:i]
			}
			return parts[:i+1]
		}
	}
	return parts
}

// reserveBatch は取得済み資産の再確認中に別の作業が完了していない場合だけ後続を確保する。
// 全体で準備枠を一つ使い、同じ段落へのシークは各 identity の既存作業に合流できる。
func (p *preparation) reserveBatch(
	ctx context.Context, epoch uint64, head *flight, parts []part, in preparationRequest,
) []*flight {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.finished != epoch || ctx.Err() != nil || head.playback == nil || head.playback.listeners == 0 {
		return nil
	}

	// 冪等キーが区間全体に依存するため、後続の競合時に一部だけを別グループで再送しない。
	if len(p.pending)+len(parts)-1 > 16 {
		return nil
	}
	for _, item := range parts[1:] {
		if p.pending[item.Identity] != nil {
			return nil
		}
	}

	// 照会と同じ排他区間で確保する。
	members := []*flight{head}
	for i := 1; i < len(parts); i++ {
		item := parts[i]
		child := &flight{
			scoped: true, owner: head.owner, auth: head.auth.Clone(), done: make(chan struct{}), cancel: head.cancel,
			bufferMs: in.BufferMs, promotion: make(chan int, 1),
			playback: &playbackFlight{
				segment: item.Segment, revision: in.Revision, previous: parts[i-1].Identity, previousJoined: parts[i-1].joinedKey(in.Revision),
				ready: make(chan struct{}), stopped: ctx.Done(),
			},
		}
		p.pending[item.Identity] = child
		members = append(members, child)
	}
	for _, member := range members {
		member.batch = members
	}
	close(p.registered)
	p.registered = make(chan struct{})
	return members
}

// batchHasDemand は同じグループに待機者や再照会猶予があるかを判定する。呼び出し側が p.mu を保持する。
func (work *flight) batchHasDemand() bool {
	for _, member := range work.batch {
		select {
		case <-member.done:
			continue
		default:
		}
		if member.waiters > 0 || member.idleTimer != nil {
			return true
		}
	}
	return false
}

// completeFlight は各音声ごとに結果を確定してから待機者へ通知する。
func (p *preparation) completeFlight(identity string, work *flight) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if work.idleTimer != nil {
		work.idleTimer.Stop()
	}
	delete(p.pending, identity)
	p.keepFollower(work)
	p.finished++
	close(work.done)
}

// synthesizeBatch は共通の前処理を一度だけ実行し、個々の音声は完了した順に元の区間へ保存する。
func (p *preparation) synthesizeBatch(
	ctx context.Context, engine batchSynthesizer, ep episode, in preparationRequest, parts []part, members []*flight,
) {
	keys := make([]string, len(parts))
	length := len(parts) - 1
	for i, item := range parts {
		keys[i] = item.joinedKey(in.Revision)
		length += utf8.RuneCountInString(item.Text)
	}

	// 結合内容・順番・切り出し位置を一件ずつ区別する。単発の昇格要求へ変換しない。
	groupKey := hash(strings.Join(keys, "|"))
	inputs := make([]synthesisRequest, len(members))
	for i, work := range members {
		inputs[i] = speechInput(work, parts[i], in)
		inputs[i].identity = hash(groupKey + "|" + strconv.Itoa(i))
		inputs[i].promote = nil
		work.result.batchSize = len(parts)
		work.result.batchPosition = i + 1
		work.result.batchCharacters = length
	}

	// 一括受付の件数と各キーの対応が確定するまでキーを解放しない。
	ctx, stop, err := p.submissionContext(ctx, in, parts, inputs)
	var receivers []awaitAudio
	if err == nil {
		defer stop()
		receivers, err = engine.submitBatch(ctx, inputs)
	}
	if err != nil || len(receivers) != len(members) {
		if err == nil {
			err = &failure{http.StatusBadGateway, "NOVEL_SHARED_TTS_RESPONSE_INVALID", false}
		}
		for i, work := range members {
			work.err = err
			p.completeFlight(parts[i].Identity, work)
		}
		return
	}

	// ログには本文、識別子、音声を含めず、受付単位の件数と文字数だけを残す。
	log.Printf("novel playback batch accepted sentences=%d characters=%d", len(members), length)

	// 共有の締切を伸ばさず各結果を回収する。遅い末尾の保存を待たずに先頭を返せる。
	var group sync.WaitGroup
	for i, receive := range receivers {
		group.Go(func() {
			work := members[i]
			defer p.completeFlight(parts[i].Identity, work)
			audio, err := receive()
			clip := parts[i]
			clip.joined = true
			p.storeSynthesis(ctx, work, ep, in, clip, audio, err, inputs[i].providerReady)
		})
	}
	group.Wait()
}

// waitForSeparatePlayback は同文の別の出現位置の完了だけを待つ。待機者にはならず、再照会で改めて保存先を確認する。
func waitForSeparatePlayback(ctx context.Context, work *flight, until time.Time) error {
	duration := playbackWait
	if !until.IsZero() {
		duration = min(duration, time.Until(until))
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-work.done:
	case <-timer.C:
	}
	return &failure{http.StatusConflict, "NOVEL_SHARED_TTS_PENDING", true}
}
