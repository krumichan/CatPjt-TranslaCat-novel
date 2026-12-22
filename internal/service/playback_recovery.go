package service

import (
	"context"
	"net/http"
	"time"
)

const (
	submissionRetention = playbackTimeout + 30*time.Second
	maxSubmissionKeys   = 1024
)

// submissionBinding は初回の合成キーと時刻だけを保持する。本文、音声、利用者情報は保存しない。
type submissionBinding struct {
	key      string
	deadline time.Time
	expires  time.Time
}

// submissionContext は一部保存後の同じ再生試行を別の単独・結合キーで再合成させない。
// 冪等性は TTS 側で保証し、ここではこのプロセスでの再接続時にキーの組み替えを防ぐ。
func (p *preparation) submissionContext(
	ctx context.Context, in preparationRequest, parts []part, inputs []synthesisRequest,
) (context.Context, context.CancelFunc, error) {
	// 明示的な再試行は必ず単独の新しい試行番号を使う。管理用ジョブの契約には介入しない。
	if in.actor <= 0 || !in.poll || in.Attempt != 0 {
		return ctx, func() {}, nil
	}
	positions := make([]string, len(parts))
	for i, item := range parts {
		positions[i] = item.joinedKey(in.Revision)
	}

	// 期限切れだけを取り除き、全ての位置が同じ合成キーのまま処理できるか先に確認する。
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	now := time.Now()
	deadline, ok := ctx.Deadline()
	if !ok || !deadline.After(now) {
		return nil, nil, context.DeadlineExceeded
	}
	for position, previous := range p.recent {
		if !previous.expires.After(now) {
			delete(p.recent, position)
		}
	}
	added := 0
	for i, position := range positions {
		previous, found := p.recent[position]
		if !found {
			added++
			continue
		}
		if previous.key != inputs[i].identity {
			return nil, nil, &failure{503, "NOVEL_SHARED_TTS_JOB_TERMINAL", true}
		}
		if previous.deadline.Before(deadline) {
			deadline = previous.deadline
		}
	}
	if !deadline.After(now) {
		return nil, nil, &failure{504, "NOVEL_SHARED_TTS_DEADLINE", true}
	}
	if len(p.recent)+added > maxSubmissionKeys {
		return nil, nil, &failure{503, "NOVEL_AUDIO_PREPARATION_BUSY", true}
	}

	// 通信前に全件を一括で保護する。応答が届かなくても未受付だと決めつけない。
	for i, position := range positions {
		if _, found := p.recent[position]; !found {
			p.recent[position] = submissionBinding{
				key: inputs[i].identity, deadline: deadline, expires: now.Add(submissionRetention),
			}
		}
	}
	child, cancel := context.WithDeadline(ctx, deadline)
	return child, cancel, nil
}

// recoverAudioHTTP は同じ絶対期限・冪等キー・本文を持つ要求に限り、503 と受付時の 429 を二度まで待つ。
// 通信結果が不明なエラー、形式不正、終了済みジョブや明示的取消は再送しない。
func recoverAudioHTTP(
	ctx context.Context, submission bool, send func() (*http.Response, error),
) (*http.Response, error) {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		response, err := send()
		if err != nil || attempt >= 2 {
			return response, err
		}
		if response.StatusCode != http.StatusServiceUnavailable &&
			!(submission && response.StatusCode == http.StatusTooManyRequests) {
			return response, nil
		}

		// 待機前に応答を閉じる。元の再生が中断された場合に追加の送信はしない。
		_ = response.Body.Close()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After((400 * time.Millisecond) << attempt):
		}
	}
}
