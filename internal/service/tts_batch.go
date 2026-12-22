package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// batchSynthesizer は一括受付後も各音声を独立して待機・保存できる合成元。
type batchSynthesizer interface {
	submitBatch(context.Context, []synthesisRequest) ([]awaitAudio, error)
}

// awaitAudio は登録済みの一件を一度だけ回収する。取り消しもその ID に限定する。
type awaitAudio func() (opusSynthesis, error)

type ttsBatchItem struct {
	Key string `json:"key"`
	ttsJobRequest
}

type ttsBatchRequest struct {
	Items []ttsBatchItem `json:"items"`
}

type ttsBatchReply struct {
	Items []struct {
		Key string `json:"key"`
		ttsJob
	} `json:"items"`
}

// submitBatch は結合内容に対応する区間単位の冪等キーを使い、受付エラー時に個別送信で再課金しない。
func (t *ttsClient) submitBatch(ctx context.Context, parts []synthesisRequest) ([]awaitAudio, error) {
	deadline, ok := ctx.Deadline()
	if !ok || len(parts) < 2 || len(parts) > maxPlaybackBatch {
		return nil, &failure{400, "NOVEL_REQUEST_INVALID", false}
	}

	// 予約済みの単一パートを同じ締切で渡す。一括要求の再照会も同じキーで解決する。
	input := ttsBatchRequest{Items: make([]ttsBatchItem, len(parts))}
	for i, part := range parts {
		input.Items[i] = ttsBatchItem{
			Key: fmt.Sprintf("%s:%d:0", part.identity, part.attempt),
			ttsJobRequest: ttsJobRequest{
				Text: part.text, Language: "ja", Voice: part.voice, Speed: 1,
				Mode: "playback", BufferMs: part.bufferMs, DeadlineMs: deadline.UnixMilli(),
			},
		}
	}

	// 全件の受付を検証してから古い終端だけを進める。成功・実行中の文は同じ ID を再取得する。
	var reply *ttsBatchReply
	attempts := make([]int, len(parts))
	for i, part := range parts {
		attempts[i] = part.attempt
	}
	for {
		var err error
		reply, err = t.offerBatch(ctx, input)
		if err != nil {
			return nil, err
		}

		changed := false
		for i, job := range reply.Items {
			if parts[i].playback && attempts[i] < maxPlaybackAttempt && job.staleTerminal(input.Items[i].DeadlineMs) {
				attempts[i]++
				input.Items[i].Key = fmt.Sprintf("%s:%d:0", parts[i].identity, attempts[i])
				changed = true
			}
		}
		if !changed {
			break
		}
	}

	receive := make([]awaitAudio, len(parts))
	ready := make(chan struct{})
	open := sync.OnceFunc(func() { close(ready) })
	readers := make(chan struct{}, 2)
	firstCheck := time.Now().Add(ttsPollInterval)
	var turn <-chan struct{} = ready
	for i, job := range reply.Items {
		sent := input.Items[i]
		// 先頭の解放後は未完了の近い文から二枠に入れる。完了済みの受付には待機を追加しない。
		var gate <-chan struct{}
		var admitted chan struct{}
		if i > 0 && (job.State == "running" || job.State == "queued") {
			gate, admitted = turn, make(chan struct{})
			turn = admitted
		}

		// 受付後の照会、ダウンロードと取消は単発時と同一の契約を使う。
		receive[i] = func() (opusSynthesis, error) {
			part := parts[i]
			// GPU 完了までは先頭だけを照会する。失敗・旧形式・終了時も後続を待たせ続けない。
			if i == 0 {
				defer open()
				notify := part.providerReady
				part.providerReady = func() {
					open()
					if notify != nil {
						notify()
					}
				}
			} else if gate != nil {
				select {
				case <-gate:
				case <-ctx.Done():
				}
			}

			// 受付済みの全 ID は取消時にも awaitChunk に渡す。通常の照会は二件までとする。
			select {
			case readers <- struct{}{}:
				defer func() { <-readers }()
			case <-ctx.Done():
			}
			if admitted != nil {
				close(admitted)
			}
			// 先頭だけが保存通知と同じ応答で音声を要求する。
			job.head = i == 0
			result, _, err := t.awaitChunk(
				ctx, sent.Key, sent.ttsJobRequest, part.promote, part.providerReady, job.ttsJob, firstCheck,
			)
			return result, err
		}
	}
	return receive, nil
}

// offerBatch は一つのキー配列を送信する。重複 ID や並び違いを含む応答で次の試行に移らない。
func (t *ttsClient) offerBatch(ctx context.Context, input ttsBatchRequest) (*ttsBatchReply, error) {
	body, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	// 全員のキー、送信順と期限を直前の JSON に固定し、途中の保存状況から組み直さない。
	res, err := recoverAudioHTTP(ctx, true, func() (*http.Response, error) {
		return t.request(ctx, http.MethodPost, ttsJobsPath+"/batch", "", body)
	})
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusAccepted {
		return nil, ttsFailure(res.StatusCode)
	}

	// 全件の対応関係が確定するまで一件も取り込まない。応答順の入れ替えと ID の重複を拒否する。
	invalid := &failure{502, "NOVEL_SHARED_TTS_RESPONSE_INVALID", false}
	var reply ttsBatchReply
	data, err := readBounded(res.Body, 64<<10)
	if err != nil || json.Unmarshal(data, &reply) != nil || len(reply.Items) != len(input.Items) {
		return nil, invalid
	}
	seen := make(map[string]bool, len(input.Items))
	for i, job := range reply.Items {
		sent := input.Items[i]
		if sent.Key != job.Key || !ttsJobID.MatchString(job.ID) || job.Format != "opus" || seen[job.ID] {
			return nil, invalid
		}
		seen[job.ID] = true
	}
	return &reply, nil
}
