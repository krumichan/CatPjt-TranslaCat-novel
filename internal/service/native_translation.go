package service

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

const nativeJobLease = 2 * time.Minute

type nativeJob struct {
	Key             string
	Shared          string
	ID              string
	SourceKey       string
	Revision        string
	Actor           int64
	Target          string
	GlossaryVersion string
	State           string
	Fence           int64
	Lease           int64
	Event           int64
	Results         map[string]string
	Errors          map[string]string
}

const nativeJobColumns = "cache_key,shared_key,job_id,source_key,revision,actor_id,target_language,glossary_version,state,fence,lease_until,event_sequence,results_json,errors_json"

type nativeTranslationCommand struct {
	Revision       string  `json:"revision"`
	IdempotencyKey string  `json:"idempotencyKey"`
	Target         *string `json:"targetLanguage"`
	RetryFailed    bool    `json:"retryFailed"`
	Segment        string  `json:"segmentId"`
}

// nativeJobFrom は現在または古い保存結果のスナップショットを失敗時に使わせない。
func nativeJobFrom(row *sql.Row) (*nativeJob, error) {
	job := nativeJob{}
	var results, jobErrors []byte
	err := row.Scan(&job.Key, &job.Shared, &job.ID, &job.SourceKey, &job.Revision, &job.Actor,
		&job.Target, &job.GlossaryVersion, &job.State, &job.Fence, &job.Lease, &job.Event, &results, &jobErrors)
	if err != nil {
		return nil, err
	}
	if json.Unmarshal(results, &job.Results) != nil || json.Unmarshal(jobErrors, &job.Errors) != nil ||
		job.Results == nil || job.Errors == nil {
		return nil, fmt.Errorf("invalid translation row")
	}
	return &job, nil
}

// readGlossary は同じ検証用 schema の、利用者・言語固有の辞書を返す。
func (n *nativeNovel) readGlossary(ctx context.Context, ep episode, actor int64, target string) (Glossary, error) {
	out := Glossary{Version: "empty-v1", Terms: map[string]string{}, Target: target}
	var raw []byte
	err := n.db.QueryRowContext(ctx, `SELECT glossary_version,terms_json FROM novel_go_glossary
		WHERE work_key=? AND actor_id=? AND target_language=?`, ep.platform+":"+ep.novel, actor, target).Scan(&out.Version, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return Glossary{}, err
	}
	if err := json.Unmarshal(raw, &out.Terms); err != nil || out.Terms == nil {
		return Glossary{}, fmt.Errorf("invalid glossary row")
	}
	return out, nil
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
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return Glossary{}, err
	}
	defer tx.Rollback()
	if err = requireNovelActor(ctx, tx, actor); err != nil {
		return Glossary{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_glossary(work_key,actor_id,target_language,glossary_version,terms_json)
		VALUES(?,?,?,'empty-v1','{}') ON DUPLICATE KEY UPDATE glossary_version=glossary_version`, work, actor, target)
	if err != nil {
		return Glossary{}, err
	}
	var current string
	err = tx.QueryRowContext(ctx, `SELECT glossary_version FROM novel_go_glossary
		WHERE work_key=? AND actor_id=? AND target_language=? FOR UPDATE`, work, actor, target).Scan(&current)
	if err != nil {
		return Glossary{}, err
	}
	if current != expected {
		return Glossary{}, &failure{409, "GLOSSARY_VERSION_CHANGED", false}
	}
	_, err = tx.ExecContext(ctx, `UPDATE novel_go_glossary SET glossary_version=?,terms_json=?
		WHERE work_key=? AND actor_id=? AND target_language=?`, version, body, work, actor, target)
	if err != nil {
		return Glossary{}, err
	}
	if err = tx.Commit(); err != nil {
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
	sort.Slice(keys, func(i, j int) bool {
		return slices.Compare(utf16.Encode([]rune(keys[i])), utf16.Encode([]rune(keys[j]))) < 0
	})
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

// appendSpringJSONString は不透明な辞書入力を JSON 文字列としてエスケープする。
func appendSpringJSONString(target []byte, value string) []byte {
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
	actorKey := hash(strings.Join(append(append([]string{}, fields...), strconv.FormatInt(actor, 10), n.fingerprint), "|"))
	sharedKey := hash(strings.Join(append(append([]string{"shared-translation-v1"}, fields...), n.fingerprint), "|"))
	return actorKey, sharedKey
}

// jobID は公開 API が受け付ける UUID 形式の不透明な仕事 ID を生成する。
func jobID() string {
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	raw[6] = (raw[6] & 15) | 64
	raw[8] = (raw[8] & 63) | 128
	value := hex.EncodeToString(raw[:])
	return value[:8] + "-" + value[8:12] + "-" + value[12:16] + "-" + value[16:20] + "-" + value[20:]
}

// latestJob は現在の actor・辞書版・原文に限定したキャッシュ結果を選ぶ。
func (n *nativeNovel) latestJob(ctx context.Context, ep episode, source nativeSource, target string, glossary Glossary, actor int64) (*nativeJob, error) {
	key, _ := n.translationKeys(ep, source, target, glossary.Version, actor)
	job, err := nativeJobFrom(n.db.QueryRowContext(ctx, "SELECT "+nativeJobColumns+" FROM novel_go_translation WHERE cache_key=?", key))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return job, err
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
	source, err := n.sourceFor(ctx, ep)
	if err != nil {
		return nil, err
	}
	if source.Revision != in.Revision {
		return nil, &failure{409, "SOURCE_REVISION_CHANGED", false}
	}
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

// reserveJob は一つの actor コマンドに一つの仕事を結び、既完了の共有結果を接続する。
func (n *nativeNovel) reserveJob(ctx context.Context, ep episode, source nativeSource, actor int64, target string, glossary Glossary, in nativeTranslationCommand) (*nativeJob, bool, error) {
	key, shared := n.translationKeys(ep, source, target, glossary.Version, actor)
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	if err = requireNovelActor(ctx, tx, actor); err != nil {
		return nil, false, err
	}
	res, err := tx.ExecContext(ctx, `INSERT IGNORE INTO novel_go_idempotency(actor_id,request_key,cache_key)
		VALUES(?,?,?)`, actor, in.IdempotencyKey, key)
	if err != nil {
		return nil, false, err
	}
	added, err := res.RowsAffected()
	if err != nil {
		return nil, false, err
	}
	var bound string
	err = tx.QueryRowContext(ctx, `SELECT cache_key FROM novel_go_idempotency
		WHERE actor_id=? AND request_key=? FOR UPDATE`, actor, in.IdempotencyKey).Scan(&bound)
	if err != nil {
		return nil, false, err
	}
	if bound != key {
		return nil, false, &failure{409, "IDEMPOTENCY_KEY_CONFLICT", false}
	}

	// キャッシュは確定済みの同一入力のみを再利用する。明示的再試行は既存仕事を更新する。
	newID := jobID()
	state := "QUEUED"
	results := []byte("{}")
	err = tx.QueryRowContext(ctx, `SELECT results_json FROM novel_go_translation WHERE shared_key=?
		AND state='SUCCEEDED' ORDER BY job_id LIMIT 1`, shared).Scan(&results)
	if err == nil {
		state = "SUCCEEDED"
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, false, err
	}
	lease := time.Now().Add(nativeJobLease).UnixMilli()
	_, err = tx.ExecContext(ctx, `INSERT INTO novel_go_translation(`+nativeJobColumns+`)
		VALUES(?,?,?,?,?,?,?,?,?,1,?,1,?,'{}') ON DUPLICATE KEY UPDATE cache_key=cache_key`,
		key, shared, newID, ep.sourceKey(), source.Revision, actor, target, glossary.Version, state, lease, results)
	if err != nil {
		return nil, false, err
	}
	query := "SELECT " + nativeJobColumns + " FROM novel_go_translation WHERE cache_key=? FOR UPDATE"
	job, err := nativeJobFrom(tx.QueryRowContext(ctx, query, key))
	if err != nil {
		return nil, false, err
	}
	enqueue := job.ID == newID && job.State == "QUEUED"
	expired := (job.State == "RUNNING" || job.State == "QUEUED") && job.Lease <= time.Now().UnixMilli()
	if added == 1 && in.RetryFailed && (expired || job.State == "FAILED" || job.State == "CANCELLED") {
		_, err = tx.ExecContext(ctx, `UPDATE novel_go_translation SET state='QUEUED',fence=fence+1,lease_until=?,
			event_sequence=event_sequence+1 WHERE cache_key=?`, lease, key)
		if err != nil {
			return nil, false, err
		}
		job, err = nativeJobFrom(tx.QueryRowContext(ctx, query, key))
		if err != nil {
			return nil, false, err
		}
		enqueue = true
	}
	if err = tx.Commit(); err != nil {
		return nil, false, err
	}
	return job, enqueue, nil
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
	res, err := n.db.ExecContext(ctx, `UPDATE novel_go_translation SET state='RUNNING',event_sequence=event_sequence+1
		WHERE cache_key=? AND fence=? AND state='QUEUED'`, job.Key, job.Fence)
	if err != nil {
		return
	}
	count, err := res.RowsAffected()
	if err != nil || count != 1 {
		return
	}

	// 旧分割予算と対応 ID を保つ。各応答の内容を検証してから部分結果を確定する。
	var pending []nativeSegment
	for _, segment := range source.Segments {
		if storyLength(segment.Plain) > 0 && (selected == "" || segment.ID == selected) {
			if _, ok := job.Results[segment.ID]; !ok {
				pending = append(pending, segment)
			}
		}
	}
	for len(pending) > 0 {
		size := 1
		budget := storyLength(pending[0].Plain)*3 + 120
		for size < len(pending) && size < 40 {
			cost := storyLength(pending[size].Plain)*3 + 120
			if budget+cost > 5000 {
				break
			}
			budget += cost
			size++
		}
		batch := pending[:size]
		translated, err := n.translator.translate(ctx, nativeTranslationInput{source.Revision, ep.sourceKey(), job.Target, n.model,
			readerPolicy(job.Target), glossary.Terms, batch})
		valid := err == nil && len(translated) == len(batch)
		for _, item := range batch {
			valid = valid && strings.TrimSpace(translated[item.ID]) != "" && len(translated[item.ID]) <= 72_000
		}
		for _, item := range batch {
			if valid {
				job.Results[item.ID] = translated[item.ID]
				delete(job.Errors, item.ID)
			} else {
				job.Errors[item.ID] = "TRANSLATION_FAILED"
			}
		}
		if !n.finishTranslationStep(ctx, job, "RUNNING") {
			return
		}
		pending = pending[size:]
	}
	state := "SUCCEEDED"
	for _, item := range source.Segments {
		if _, ok := job.Results[item.ID]; !ok && storyLength(item.Plain) > 0 {
			state = "FAILED"
			break
		}
	}
	n.finishTranslationStep(ctx, job, state)
}

// finishTranslationStep は取消・回の改版・後続 lease と競合した結果を書き込まない。
func (n *nativeNovel) finishTranslationStep(ctx context.Context, job nativeJob, state string) bool {
	results, _ := json.Marshal(job.Results)
	jobErrors, _ := json.Marshal(job.Errors)
	res, err := n.db.ExecContext(ctx, `UPDATE novel_go_translation SET state=?,results_json=?,errors_json=?,
		event_sequence=event_sequence+1 WHERE cache_key=? AND fence=? AND state='RUNNING'
		AND EXISTS(SELECT 1 FROM novel_go_source_current WHERE source_key=? AND revision=?)`,
		state, results, jobErrors, job.Key, job.Fence, job.SourceKey, job.Revision)
	if err != nil {
		return false
	}
	count, err := res.RowsAffected()
	return err == nil && count == 1
}

// ownedJob は URL、仕事 ID、JWT の actor が全て一致した場合だけ結果を取得する。
func (n *nativeNovel) ownedJob(ctx context.Context, ep episode, actor int64, id string) (*nativeJob, error) {
	if !routeID.MatchString(id) {
		return nil, &failure{400, "NOVEL_REQUEST_INVALID", false}
	}
	job, err := nativeJobFrom(n.db.QueryRowContext(ctx, "SELECT "+nativeJobColumns+
		" FROM novel_go_translation WHERE job_id=? AND source_key=? AND actor_id=?", id, ep.sourceKey(), actor))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &failure{404, "JOB_NOT_FOUND", false}
	}
	if err != nil {
		return nil, err
	}
	if (job.State == "QUEUED" || job.State == "RUNNING") && job.Lease <= time.Now().UnixMilli() {
		_, err = n.db.ExecContext(ctx, `UPDATE novel_go_translation SET state='FAILED',fence=fence+1,event_sequence=event_sequence+1
			WHERE cache_key=? AND fence=? AND state IN ('QUEUED','RUNNING') AND lease_until<=?`, job.Key, job.Fence, time.Now().UnixMilli())
		if err != nil {
			return nil, err
		}
		return nativeJobFrom(n.db.QueryRowContext(ctx, "SELECT "+nativeJobColumns+" FROM novel_go_translation WHERE cache_key=?", job.Key))
	}
	return job, nil
}

// jobStatus は現在版と独立した履歴の原文から表示を復元する。
func (n *nativeNovel) jobStatus(ctx context.Context, ep episode, actor int64, id string) (map[string]any, error) {
	job, err := n.ownedJob(ctx, ep, actor, id)
	if err != nil {
		return nil, err
	}
	var source nativeSource
	var data []byte
	err = n.db.QueryRowContext(ctx, `SELECT source_json FROM novel_go_source_revision WHERE source_key=? AND revision=?`, ep.sourceKey(), job.Revision).Scan(&data)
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
	_, err = n.db.ExecContext(ctx, `UPDATE novel_go_translation SET state='CANCELLED',fence=fence+1,event_sequence=event_sequence+1
		WHERE cache_key=? AND fence=? AND state IN ('QUEUED','RUNNING')`, job.Key, job.Fence)
	if err != nil {
		return nil, err
	}
	return n.jobStatus(ctx, ep, actor, id)
}
