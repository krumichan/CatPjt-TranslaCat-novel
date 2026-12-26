package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"translacat/novel/internal/translation"
	"unicode/utf16"
	"unicode/utf8"
)

type nativeJob = translation.Job

type nativeTranslationCommand struct {
	repair         *nativeJob
	Revision       string  `json:"revision"`
	IdempotencyKey string  `json:"idempotencyKey"`
	Target         *string `json:"targetLanguage"`
	RetryFailed    bool    `json:"retryFailed"`
	Segment        string  `json:"segmentId"`
}

// readGlossary は作品・利用者・対象言語で辞書を読み、未登録の初期版を返す。
func (n *nativeNovel) readGlossary(ctx context.Context, ep episode, actor int64, target string) (Glossary, error) {
	return n.translations.ReadGlossary(ctx, ep.platform+":"+ep.novel, actor, target)
}

// saveGlossary は Spring の version 比較と actor・言語境界をトランザクションで保つ。
func (n *nativeNovel) saveGlossary(ctx context.Context, ep episode, actor int64, target, expected string, terms map[string]string) (Glossary, error) {
	if !routeID.MatchString(expected) || terms == nil || len(terms) > 100 {
		return Glossary{}, &failure{400, "NOVEL_GLOSSARY_INVALID", false}
	}
	size := 0
	for src, dst := range terms {
		a, b := len(utf16.Encode([]rune(src))), len(utf16.Encode([]rune(dst)))
		if strings.TrimSpace(src) == "" || strings.TrimSpace(dst) == "" || a > 128 || b > 128 {
			return Glossary{}, &failure{400, "NOVEL_GLOSSARY_INVALID", false}
		}
		size += a + b
	}
	if size > 4000 {
		return Glossary{}, &failure{422, "GLOSSARY_INVALID", false}
	}
	body := springGlossaryJSON(terms)
	if len(body) > 6000 {
		return Glossary{}, &failure{413, "GLOSSARY_TOO_LARGE", false}
	}
	version := "empty-v1"
	if len(terms) > 0 {
		version = hash("glossary-context-v1:" + string(body))
	}

	// 未登録と並行更新を同じ一行で直列化する。比較失敗時は新規行も反映しない。
	work := ep.platform + ":" + ep.novel
	err := n.translations.SaveGlossary(ctx, work, actor, target, expected, version, body)
	if errors.Is(err, translation.ErrGlossaryChanged) {
		return Glossary{}, &failure{409, "GLOSSARY_VERSION_CHANGED", false}
	}
	if err != nil {
		return Glossary{}, err
	}
	return Glossary{Version: version, Terms: terms, Target: target}, nil
}

// springGlossaryJSON は Jackson の文字列と Java TreeMap の UTF-16 ソートを再現する。
func springGlossaryJSON(terms map[string]string) []byte {
	keys := make([]string, 0, len(terms))
	for key := range terms {
		keys = append(keys, key)
	}
	// Go のマップ順を使わず、従来と同じコード単位順で並べてからバージョン計算用のバイト列を作る。
	sort.Slice(keys, func(i, j int) bool {
		return slices.Compare(utf16.Encode([]rune(keys[i])), utf16.Encode([]rune(keys[j]))) < 0
	})

	// 決まった順でキーと値を同じ文字列形式にし、余分な改行を追加しない。
	data := []byte{'{'}
	for index, key := range keys {
		if index > 0 {
			data = append(data, ',')
		}
		data = appendSpringJSONString(data, key)
		data = append(data, ':')
		data = appendSpringJSONString(data, terms[key])
	}
	return append(data, '}')
}

// appendSpringJSONString は辞書の文字列を Spring と同じ形式で JSON 文字列にし、受け取ったバッファの末尾へ追加する。
// 制御文字をエスケープし、その他のルーンは UTF-8 のまま保持して互換キャッシュキーの材料にできるようにする。
func appendSpringJSONString(target []byte, value string) []byte {
	// キャッシュキーの一致に必要な引用符と制御文字だけを、元の文字順のままエスケープする。
	target = append(target, '"')
	for _, r := range value {
		switch r {
		case '"', '\\':
			target = append(target, '\\', byte(r))
		case '\b':
			target = append(target, '\\', 'b')
		case '\f':
			target = append(target, '\\', 'f')
		case '\n':
			target = append(target, '\\', 'n')
		case '\r':
			target = append(target, '\\', 'r')
		case '\t':
			target = append(target, '\\', 't')
		default:
			if r < 0x20 {
				target = fmt.Appendf(target, "\\u%04X", r)
			} else {
				target = utf8.AppendRune(target, r)
			}
		}
	}
	return append(target, '"')
}

// translationKeys は Java TranslationPolicy の actor 別 identity と共有 identity を再現する。
func (n *nativeNovel) translationKeys(ep episode, source nativeSource, target, glossary string, actor int64) (string, string) {
	fields := []string{ep.sourceKey(), source.Revision, source.Segmentation, target, readerPolicy(target),
		"segment-items-v2-compact", glossary, n.model}

	// actor の仕事を検索するキーには actor ID を含める。同じ翻訳条件を共有可能な結果として照合するキーは別の接頭辞を使う。
	actorKey := hash(strings.Join(append(append([]string{}, fields...), strconv.FormatInt(actor, 10), n.fingerprint), "|"))
	sharedKey := hash(strings.Join(append(append([]string{"shared-translation-v1"}, fields...), n.fingerprint), "|"))
	return actorKey, sharedKey
}

// latestJob は利用者・原文・対象言語・辞書版を含む翻訳キャッシュの該当行を返す。
// 該当行がなければ nil と nil を返し、DB からの読み取りに失敗した場合は元のエラーを返す。
func (n *nativeNovel) latestJob(ctx context.Context, ep episode, source nativeSource, target string, glossary Glossary, actor int64) (*nativeJob, error) {
	// 接続と版を共に外した場合は別のモデルの結果を推測せず、原文だけを表示する。
	if n.model == "" || n.fingerprint == "" {
		return nil, nil
	}
	key, _ := n.translationKeys(ep, source, target, glossary.Version, actor)
	return n.translations.Latest(ctx, key)
}

// reader は現在の原文と、言語・辞書版に一致する確定または実行中の結果を返す。
func (n *nativeNovel) reader(ctx context.Context, ep episode, actor int64, target string) (map[string]any, error) {
	source, err := n.sourceFor(ctx, ep)
	if err != nil {
		return nil, err
	}
	glossary, err := n.readGlossary(ctx, ep, actor, target)
	if err != nil {
		return nil, err
	}

	// 原文と個人辞書の版を決めてから結果を照会する。古い版や別の対象言語の結果は表示しない。
	job, err := n.latestJob(ctx, ep, source, target, glossary, actor)
	if err != nil {
		return nil, err
	}
	return nativeSnapshot(ep, n.displayedSource(ctx, source), job, glossary.Version, target), nil
}

// startTranslation は冪等キーと結果キャッシュを一つのトランザクションで確定する。
func (n *nativeNovel) startTranslation(ctx context.Context, ep episode, actor int64, target string, in nativeTranslationCommand) (map[string]any, error) {
	if !routeID.MatchString(in.IdempotencyKey) || !sourceRevision.MatchString(in.Revision) {
		return nil, &failure{400, "NOVEL_REQUEST_INVALID", false}
	}

	// 実行できない要求で原文取得や冪等キーの予約を行わない。再接続後に同じキーで開始できる。
	if n.translator == nil {
		return nil, &failure{503, "NOVEL_DEPENDENCY_UNAVAILABLE", true}
	}

	source, err := n.sourceFor(ctx, ep)
	if err != nil {
		return nil, err
	}
	if source.Revision != in.Revision {
		return nil, &failure{409, "SOURCE_REVISION_CHANGED", false}
	}
	// 原文のリビジョン確認後に用語集版を取り、両方を固定した仕事だけを予約する。
	glossary, err := n.readGlossary(ctx, ep, actor, target)
	if err != nil {
		return nil, err
	}
	job, enqueue, err := n.reserveJob(ctx, ep, source, actor, target, glossary, in)
	if err != nil {
		return nil, err
	}
	// 応答を構築してからワーカーに結果 map の所有権を渡す。
	snapshot := nativeSnapshot(ep, n.displayedSource(ctx, source), job, glossary.Version, target)
	if enqueue {
		go n.translateJob(ep, source, *job, glossary, in.Segment)
	}
	return snapshot, nil
}

// reserveJob は actor・原文・辞書版を固定し、保存側で同じ要求とキャッシュを確定する。
func (n *nativeNovel) reserveJob(ctx context.Context, ep episode, source nativeSource, actor int64, target string, glossary Glossary, in nativeTranslationCommand) (*nativeJob, bool, error) {
	key, shared := n.translationKeys(ep, source, target, glossary.Version, actor)
	var repairID string
	if previous := in.repair; previous != nil {
		if previous.GlossaryVersion != glossary.Version {
			return nil, false, &failure{409, "GLOSSARY_VERSION_CHANGED", false}
		}
		if previous.Key != key {
			return nil, false, &failure{409, "TRANSLATION_POLICY_CHANGED", false}
		}

		// 期限切れで未生成の文も許可する。空行・確定済み・別の回の ID は除く。
		if in.Segment != "" && !slices.ContainsFunc(source.Segments, func(item nativeSegment) bool {
			_, saved := previous.Results[item.ID]
			return item.ID == in.Segment && storyLength(item.Plain) > 0 && !saved
		}) {
			return nil, false, &failure{404, "SEGMENT_NOT_FOUND", false}
		}
		repairID = previous.ID
	}

	batches := translationBatches(source, in.repair, in.Segment)
	job, enqueue, err := n.translations.Reserve(ctx, translation.Reservation{
		RepairID:        repairID,
		BatchCount:      len(batches),
		Actor:           actor,
		RequestKey:      in.IdempotencyKey,
		Key:             key,
		SharedKey:       shared,
		SourceKey:       ep.sourceKey(),
		Revision:        source.Revision,
		Target:          target,
		GlossaryVersion: glossary.Version,
		RetryFailed:     in.RetryFailed,
	})
	if errors.Is(err, translation.ErrRequestBound) {
		return nil, false, &failure{409, "IDEMPOTENCY_KEY_CONFLICT", false}
	}
	if errors.Is(err, translation.ErrJobActive) {
		return nil, false, &failure{409, "TRANSLATION_IN_PROGRESS", true}
	}
	if errors.Is(err, translation.ErrJobMissing) {
		return nil, false, &failure{404, "JOB_NOT_FOUND", false}
	}
	return job, enqueue, err
}

// recordTranslations は未知 ID や通信失敗の応答を破棄し、欠落・空文字だけなら該当文を再試行対象とする。
func recordTranslations(job *nativeJob, batch []nativeSegment, texts map[string]string, err error) {
	code := "TRANSLATION_FAILED"
	var upstream *failure
	if errors.As(err, &upstream) && upstream.code == "TRANSLATION_UPSTREAM_FAILED" {
		code = upstream.code
	}

	// 重複は HTTP アダプターで拒否済み。要求外の ID があれば対応関係を信頼しない。
	valid := err == nil
	for id := range texts {
		if !slices.ContainsFunc(batch, func(item nativeSegment) bool { return id == item.ID }) {
			valid = false
			break
		}
	}
	for _, item := range batch {
		text := texts[item.ID]
		if valid && strings.TrimSpace(text) != "" && len(text) <= 72_000 {
			job.Results[item.ID] = text
			delete(job.Errors, item.ID)
		} else {
			job.Errors[item.ID] = code
		}
	}
}

// translationBatches は未保存の本文だけを原文順にまとめ、予約と実行で同じ分割を使う。
func translationBatches(source nativeSource, job *nativeJob, selected string) [][]nativeSegment {
	var pending []nativeSegment
	for _, segment := range source.Segments {
		if storyLength(segment.Plain) == 0 || (selected != "" && segment.ID != selected) {
			continue
		}
		if job != nil {
			if _, saved := job.Results[segment.ID]; saved {
				continue
			}
		}
		pending = append(pending, segment)
	}

	// 失敗した範囲を明示的に復旧するときだけ予算を半分にし、同じ失敗の影響を限定する。
	var batches [][]nativeSegment
	for len(pending) > 0 {
		limit := 5000
		if job != nil && job.Errors[pending[0].ID] != "" {
			limit /= 2
		}
		size := 1
		budget := storyLength(pending[0].Plain)*3 + 120
		for size < len(pending) && size < 40 {
			cost := storyLength(pending[size].Plain)*3 + 120
			if budget+cost > limit {
				break
			}
			budget += cost
			size++
		}
		batches = append(batches, pending[:size])
		pending = pending[size:]
	}
	return batches
}

// translateJob は期限と fence を共有し、モデル障害が確定済みの部分を消さないようにする。
func (n *nativeNovel) translateJob(ep episode, source nativeSource, job nativeJob, glossary Glossary, selected string) {
	ctx, cancel := context.WithDeadline(n.ctx, time.UnixMilli(job.Lease))
	defer cancel()
	select {
	case n.slots <- struct{}{}:
		defer func() { <-n.slots }()
	case <-ctx.Done():
		return
	}
	// 実行枠を得ても、予約時の fence が一致する場合だけ RUNNING にする。取消や再試行が先なら外部を呼ばない。
	if !n.translations.Begin(ctx, job) {
		return
	}

	// 保存時点で確定している文を除外し、各応答を検査してから次へ進む。
	for _, batch := range translationBatches(source, &job, selected) {
		translated, err := n.translator.translate(ctx, nativeTranslationInput{source.Revision, ep.sourceKey(), job.Target, n.model,
			readerPolicy(job.Target), glossary.Terms, batch})
		recordTranslations(&job, batch, translated, err)

		// 現行の部分成功・再試行判定を維持し、今回の ID だけを保存境界に渡す。
		step := job
		step.Results, step.Errors = make(map[string]string), make(map[string]string)
		for _, item := range batch {
			if text, ok := job.Results[item.ID]; ok {
				step.Results[item.ID] = text
			} else {
				step.Errors[item.ID] = job.Errors[item.ID]
			}
		}
		if !n.translations.FinishStep(ctx, step, "RUNNING") {
			return
		}
	}
	// 指定範囲の実行が完了しても、本文のある全パートに結果が揃った場合だけ回を成功とする。
	state := "SUCCEEDED"
	for _, item := range source.Segments {
		if _, ok := job.Results[item.ID]; !ok && storyLength(item.Plain) > 0 {
			state = "FAILED"
			break
		}
	}
	n.translations.FinishStep(ctx, job, state)
}

// ownedJob は URL、仕事 ID、JWT の actor が全て一致した場合だけ結果を取得する。
func (n *nativeNovel) ownedJob(ctx context.Context, ep episode, actor int64, id string) (*nativeJob, error) {
	if !routeID.MatchString(id) {
		return nil, &failure{400, "NOVEL_REQUEST_INVALID", false}
	}
	job, err := n.translations.Owned(ctx, ep.sourceKey(), actor, id)
	if errors.Is(err, translation.ErrJobMissing) {
		return nil, &failure{404, "JOB_NOT_FOUND", false}
	}
	return job, err
}

// jobStatus は現在版と独立した履歴の原文から表示を復元する。
func (n *nativeNovel) jobStatus(ctx context.Context, ep episode, actor int64, id string) (map[string]any, error) {
	job, err := n.ownedJob(ctx, ep, actor, id)
	if err != nil {
		return nil, err
	}

	// 現在の配信ページではなく、仕事を開始した版を読み直して同じ本文と訳文を組み立てる。
	var source nativeSource
	data, err := n.translations.ReadSourceRevision(ctx, ep.sourceKey(), job.Revision)
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(data, &source); err != nil {
		return nil, err
	}
	return nativeSnapshot(ep, n.displayedSource(ctx, source), job, job.GlossaryVersion, job.Target), nil
}

// cancelTranslation は実行中の仕事にだけ fence を進め、確定済みの結果を残す。
func (n *nativeNovel) cancelTranslation(ctx context.Context, ep episode, actor int64, id string) (map[string]any, error) {
	job, err := n.ownedJob(ctx, ep, actor, id)
	if err != nil {
		return nil, err
	}

	// 照会後に仕事が完了していた場合には既存結果を残し、取消後の状態を同じ所有者で再読する。
	err = n.translations.Cancel(ctx, *job)
	if err != nil {
		return nil, err
	}
	return n.jobStatus(ctx, ep, actor, id)
}
