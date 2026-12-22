package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"translacat/novel/internal/narration"

	"github.com/gin-gonic/gin"
)

const (
	preparedModel      = "qwen3-tts-0.6b-base-int4"
	preparedFormat     = "audio/ogg"
	preparationTimeout = 90 * time.Second
	// 新しい原文再生だけに GPU の起動待ちを確保し、管理用の期限は維持する。
	playbackTimeout = 180 * time.Second

	// Core の 40 秒制限に達する前に待機だけを区切る。再接続しても作業の期限は更新しない。
	playbackWait = 18 * time.Second
	// 待機応答から次の認証・原文照合までの往復を許す。明示的な切断の猶予は 300 ms のまま。
	playbackReconnect = 12 * time.Second
)

var (
	routeID      = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
	numericID    = regexp.MustCompile(`^[1-9][0-9]{0,31}$`)
	ncode        = regexp.MustCompile(`^n[0-9]{1,8}[a-z]{1,4}$`)
	narouEpisode = regexp.MustCompile(`^[1-9][0-9]{0,7}$`)
)

// episode は Spring の大きな ID と短編エイリアスを文字列のまま保持する。
type episode struct {
	platform string
	novel    string
	id       string
}

// parseEpisode は照合用キーに Spring の正規化を適用する。
func parseEpisode(path string) (episode, bool) {
	pieces := strings.Split(path, "/")
	if len(pieces) != 3 || !routeID.MatchString(pieces[0]) ||
		!routeID.MatchString(pieces[1]) || !routeID.MatchString(pieces[2]) {
		return episode{}, false
	}
	value := episode{strings.ToLower(pieces[0]), pieces[1], pieces[2]}
	switch value.platform {
	case "kakuyomu":
		return value, numericID.MatchString(value.novel) && numericID.MatchString(value.id)
	case "syosetu", "syosyetu":
		value.platform = "syosyetu"
		value.novel = strings.ToLower(value.novel)
		if value.id == "0" {
			value.id = "short"
		}
		return value, ncode.MatchString(value.novel) && (value.id == "short" || narouEpisode.MatchString(value.id))
	default:
		return episode{}, false
	}
}

type part struct {
	joined      bool   // 許可された一括処理で保存する場合だけ有効。
	joinedReady bool   // 単独音声の準備・公開計画とは区別する。
	Segment     string `json:"segmentId"`
	Index       int    `json:"partIndex"`
	Text        string `json:"text"`
	TextHash    string `json:"textSha256"`
	Identity    string `json:"identity"`
	Ready       bool   `json:"ready"`
}

type plan struct {
	Revision  string `json:"revision"`
	Parts     []part `json:"parts"`
	Published bool   `json:"published"`
}

type preparationRequest struct {
	Revision       string `json:"revision"`
	Segment        string `json:"segmentId"`
	Index          int    `json:"partIndex"`
	Voice          string `json:"voice"`
	LookAhead      int    `json:"lookAhead"`
	BufferMs       int    `json:"bufferMs"`
	Attempt        int    `json:"retryAttempt"`
	poll           bool
	batchNext      []string
	batchHead      string
	waitUntil      time.Time
	previous       string
	previousJoined string
	overlap        *flight
	resume         *flight
	actor          int64 // nativeAuthority が検証した再生要求の利用者。JSON からは受け付けない。
}

type partResult struct {
	Segment     string `json:"segmentId"`
	Index       int    `json:"partIndex"`
	Disposition string `json:"cacheDisposition"`
}

type preparationResult struct {
	Revision  string       `json:"revision"`
	Published bool         `json:"published"`
	Parts     []partResult `json:"parts"`
}

type audioStore interface {
	plan(context.Context, http.Header, episode, string) (plan, error)
	upload(context.Context, http.Header, episode, string, string, part, []byte) error
}

// playbackUploader は保存直後の読み戻し結果を同じ再生処理にだけ引き渡せる保存先。
type playbackUploader interface {
	uploadVerified(context.Context, http.Header, episode, string, string, part, []byte) (*verifiedPlayback, error)
}

type synthesizer interface {
	opus(context.Context, synthesisRequest) (opusSynthesis, error)
}

// preparedAudio は資産の準備結果と、現在の TTS 合成を確認できたかどうかを伝える。
type preparedAudio struct {
	batchSize, batchPosition, batchCharacters int
	verified                                  *verifiedPlayback
	disposition                               string
	fresh                                     bool
}

type flight struct {
	scoped    bool // 予約時点から結合候補を同じ文脈の再生に限定する。
	batch     []*flight
	playback  *playbackFlight
	owner     int64
	auth      http.Header
	done      chan struct{}
	result    preparedAudio
	err       error
	waiters   int
	cancel    context.CancelFunc
	idleTimer *time.Timer
	bufferMs  int
	promotion chan int
}

type failure struct {
	status    int
	code      string
	retryable bool
}

// Error は依存先の本文や秘密値を含まないコードを返す。
func (e *failure) Error() string { return e.code }

type preparation struct {
	ctx        context.Context
	store      audioStore
	speech     synthesizer
	mu         sync.Mutex
	pending    map[string]*flight
	delivery   map[string]*deliverySlot
	recent     map[string]submissionBinding
	finished   uint64 // 計画取得中に別の作業が完了したかを確認する。
	registered chan struct{}
	slots      chan struct{}
}

// newPreparation は同一共有資産の処理を結合し、同時合成を上限内に抑える。
func newPreparation(ctx context.Context, store audioStore, speech synthesizer) *preparation {
	return &preparation{
		ctx: ctx, store: store, speech: speech, pending: map[string]*flight{},
		registered: make(chan struct{}), slots: make(chan struct{}, 2),
		recent: make(map[string]submissionBinding),
	}
}

// serve は既存の管理者権限で許可された、限定された範囲の準備だけを行う。
func (p *preparation) serve(c *gin.Context) {
	w, r := c.Writer, c.Request
	if site := r.Header.Get("Sec-Fetch-Site"); site != "" && site != "same-origin" && site != "none" {
		writeProblem(w, 403, "NOVEL_PREPARATION_ORIGIN_INVALID", false)
		return
	}
	ep, valid := parseEpisode(c.Param("platform") + "/" + c.Param("novel") + "/" + c.Param("episode"))
	contentType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	var input preparationRequest
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	if !valid || contentType != "application/json" || c.ShouldBindWith(&input, strictPreparationBinding{}) != nil ||
		!routeID.MatchString(input.Revision) ||
		(input.Segment != "" && !routeID.MatchString(input.Segment)) ||
		input.Index < 0 || input.Index > 4095 || (input.Segment == "" && input.Index != 0) ||
		input.LookAhead < 0 || input.LookAhead > 2 ||
		input.BufferMs < 0 || input.BufferMs > 3_600_000 || input.Attempt < 0 || input.Attempt > 31 ||
		(input.Voice != "qwen-prepared-01" && input.Voice != "qwen-prepared-02") {
		writeProblem(w, 400, "NOVEL_REQUEST_INVALID", false)
		return
	}
	result, err := p.prepare(r.Context(), r.Header, ep, input)
	if r.Context().Err() != nil {
		return
	}
	var problem *failure
	switch {
	case errors.As(err, &problem):
		writeProblem(w, problem.status, problem.code, problem.retryable)
	case errors.Is(err, context.DeadlineExceeded):
		writeProblem(w, 504, "NOVEL_SHARED_TTS_DEADLINE", true)
	case err != nil:
		writeProblem(w, 503, "NOVEL_AUDIO_PREPARATION_UNAVAILABLE", true)
	default:
		writeJSON(w, 200, result)
	}
}

type strictPreparationBinding struct{}

func (strictPreparationBinding) Name() string { return "novel-preparation-json" }

// Bind はこのルートだけで余分な JSON 値やクライアント指定のテキストを拒否する。
func (strictPreparationBinding) Bind(r *http.Request, input any) error {
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(input); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("request must contain one JSON value")
	}
	return nil
}

// prepare は現在の revision と管理者セッションを毎回確認し、要求位置から順番に準備する。
func (p *preparation) prepare(ctx context.Context, auth http.Header, ep episode, in preparationRequest) (preparationResult, error) {
	current, err := p.store.plan(ctx, auth, ep, in.Voice)
	if err != nil {
		return preparationResult{}, err
	}
	if current.Revision != in.Revision {
		return preparationResult{}, &failure{409, "SOURCE_REVISION_CONFLICT", false}
	}
	if len(current.Parts) == 0 {
		return preparationResult{}, &failure{404, "SEGMENT_NOT_FOUND", false}
	}

	start := 0
	if in.Segment != "" {
		start = partPosition(current.Parts, in.Segment, in.Index)
		if start == -1 {
			return preparationResult{}, &failure{404, "SEGMENT_NOT_FOUND", false}
		}
	}
	end := min(len(current.Parts), start+1+in.LookAhead)
	result := preparationResult{Revision: current.Revision, Published: current.Published, Parts: make([]partResult, 0, end-start)}
	for _, item := range current.Parts[start:end] {
		if !validPart(ep, in.Voice, item) {
			return preparationResult{}, &failure{502, "NOVEL_AUDIO_PLAN_INVALID", false}
		}
		disposition := "ready"
		if !item.Ready {
			ready, err := p.obtain(ctx, auth, ep, in, item)
			if err != nil {
				return preparationResult{}, err
			}
			disposition = ready.disposition
		}
		result.Parts = append(result.Parts, partResult{item.Segment, item.Index, disposition})
	}
	return result, nil
}

// partPosition は Spring が返した順番を維持しながら位置を探す。
func partPosition(parts []part, segment string, index int) int {
	for i, item := range parts {
		if item.Segment == segment && item.Index == index {
			return i
		}
	}
	return -1
}

// validPart は指定回の音声断片の位置、テキストハッシュ、旧 Spring と共有する Opus 識別子を照合する。
// 不正な位置、空のテキスト、異なる原文・音声の識別子は合成に渡さず false を返す。
func validPart(ep episode, voice string, item part) bool {
	if !routeID.MatchString(item.Segment) ||
		item.Index < 0 ||
		item.Index > 4095 ||
		strings.TrimSpace(item.Text) == "" {
		return false
	}

	// 入力が許容できる断片だと確認してからハッシュを取り直し、クライアントが送った識別値をそのまま信用しない。
	textHash := hash(item.Text)
	sourceKey := strings.Join([]string{ep.platform, ep.novel, ep.id}, ":")
	identity := hash(strings.Join([]string{
		sourceKey, "shared-audio", "ja", strconv.Itoa(item.Index), textHash, voice + "-v1", preparedModel, "opus-24k-v1",
	}, "|"))
	return item.TextHash == textHash && item.Identity == identity
}

// hash は UTF-8 文字列の共有キャッシュ照合に使う SHA-256 を返す。
func hash(text string) string {
	hash := sha256.Sum256([]byte(text))
	return hex.EncodeToString(hash[:])
}

// obtain は同じ資産への合成を結合し、接続が残る間は他の呼び出しのために続行する。
func (p *preparation) obtain(ctx context.Context, auth http.Header, ep episode, in preparationRequest, item part) (preparedAudio, error) {
	if err := ctx.Err(); err != nil {
		return preparedAudio{}, err
	}

	// 合成・保存は同じ資産につき一度だけ起動し、再照会では元の作業に参加する。
	p.mu.Lock()
	work := p.pending[item.Identity]
	if resumed := in.resume; resumed != nil && resumed != work {
		// 照合直後に完了した作業の結果だけを返し、別の作業や新規合成には進まない。
		p.mu.Unlock()
		select {
		case <-resumed.done:
			return resumed.result, resumed.err
		case <-ctx.Done():
			return preparedAudio{}, ctx.Err()
		}
	}
	if work != nil && work.scoped && (work.playback == nil || work.playback.segment != item.Segment ||
		work.playback.revision != in.Revision || in.actor <= 0) {
		// 旧キーが同じでも別の出現位置や管理用処理には結合音声を渡さず、所有権も更新しない。
		p.mu.Unlock()
		return preparedAudio{}, waitForSeparatePlayback(ctx, work, in.waitUntil)
	}
	if work == nil {
		if len(p.pending) >= 16 {
			p.mu.Unlock()
			return preparedAudio{}, &failure{503, "NOVEL_AUDIO_PREPARATION_BUSY", true}
		}
		limit := preparationTimeout
		if in.actor > 0 && in.poll {
			limit = playbackTimeout
		}
		workCtx, cancel := context.WithTimeout(p.ctx, limit)
		work = &flight{
			owner: in.actor, auth: auth.Clone(),
			done: make(chan struct{}), cancel: cancel,
			bufferMs: in.BufferMs, promotion: make(chan int, 1),
		}
		// 所有者と単一パートの出所を固定し、同時に到着した後続要求に登録を伝える。
		if in.actor > 0 && in.poll && item.Index == 0 {
			work.scoped = len(in.batchNext) > 0 && in.Attempt == 0
			work.playback = &playbackFlight{
				segment: item.Segment, revision: in.Revision, batchHead: in.batchHead, previous: in.previous, previousJoined: in.previousJoined,
				ready: make(chan struct{}), stopped: workCtx.Done(),
			}
			close(p.registered)
			p.registered = make(chan struct{})
		}
		p.pending[item.Identity] = work
		go p.generate(workCtx, work, ep, in, item)
	} else if in.poll && in.actor > 0 && in.actor == work.owner {
		// 同じ本人の再照会でのみ短命の委任を更新する。別の利用者は作業を共有しても所有者にはならない。
		work.auth.Set("Authorization", auth.Get("Authorization"))
		for _, member := range work.batch {
			member.auth.Set("Authorization", auth.Get("Authorization"))
		}
	}
	work.waiters++
	if work.playback != nil && in.actor == work.owner {
		work.playback.listeners++
	}
	if work.idleTimer != nil {
		work.idleTimer.Stop()
		work.idleTimer = nil
	}
	if in.BufferMs < work.bufferMs {
		work.bufferMs = in.BufferMs
		select {
		case <-work.promotion:
		default:
		}
		work.promotion <- in.BufferMs
	}
	p.mu.Unlock()
	// 明示的な区間再生の照会だけに中間応答を返す。管理用の準備と旧クライアントは従来どおり待つ。
	grace := 300 * time.Millisecond
	defer func() { p.leave(item.Identity, in.actor, work, grace) }()
	var wake <-chan time.Time
	var commitUntil time.Time
	if in.poll {
		// 先行待ちと自分の待ちを一つの応答期限に収める。
		duration := playbackWait
		if !in.waitUntil.IsZero() {
			duration = min(duration, time.Until(in.waitUntil))
		}
		timer := time.NewTimer(duration)
		defer timer.Stop()
		wake = timer.C
		// 先行待ち込みで最大 24 秒。再接続しても合成の絶対期限は変えない。
		if duration > 0 && work.playback != nil && work.owner == in.actor && work.scoped {
			commitUntil = time.Now().Add(duration + 6*time.Second)
		}
	}

	select {
	case <-ctx.Done():
		return preparedAudio{}, ctx.Err()
	case <-work.done:
		return work.result, work.err
	case <-wake:
		// 先頭の GPU 完了後に限り、保存中の再接続を一度だけ省く。
		if remaining := time.Until(commitUntil); remaining > 0 && p.committingHead(work) {
			timer := time.NewTimer(remaining)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return preparedAudio{}, ctx.Err()
			case <-work.done:
				return work.result, work.err
			case <-timer.C:
			}
		}

		// 同時に完了・切断した場合は再接続を要求しない。
		select {
		case <-ctx.Done():
			return preparedAudio{}, ctx.Err()
		case <-work.done:
			return work.result, work.err
		default:
			grace = playbackReconnect
			return preparedAudio{}, &failure{http.StatusConflict, "NOVEL_SHARED_TTS_PENDING", true}
		}
	}
}

// committingHead は予約が確定した先頭だけを対象にし、後続の完了を待たない。
func (p *preparation) committingHead(work *flight) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(work.batch) < 2 || work.batch[0] != work {
		return false
	}
	select {
	case <-work.playback.ready:
		return true
	default:
		return false
	}
}

// awaitExisting は先の要求の完了だけを待つ。中断された先行要求を再開したり、合成枠を取得したりしない。
func (p *preparation) awaitExisting(ctx context.Context, identity string) (bool, error) {
	p.mu.Lock()
	work := p.pending[identity]
	p.mu.Unlock()
	if work == nil {
		return false, nil
	}

	select {
	case <-ctx.Done():
		return true, ctx.Err()
	case <-work.done:
		return true, work.err
	}
}

// leave はシーク直後の短い再接続期間を確保し、待ち手がいない試行だけを中断する。
func (p *preparation) leave(identity string, actor int64, work *flight, grace time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pending[identity] != work {
		return
	}
	work.waiters--
	if work.playback != nil && actor == work.owner {
		work.playback.listeners--
	}
	if work.waiters != 0 {
		return
	}

	// 再照会で既に置き換えたタイマーが、後続の待機期間中に作業を取り消さないようにする。
	var timer *time.Timer
	timer = time.AfterFunc(grace, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.pending[identity] == work && work.waiters == 0 && work.idleTimer == timer {
			work.idleTimer = nil
			if !work.batchHasDemand() {
				work.cancel()
			}
		}
	})
	work.idleTimer = timer
}

// flightAuth は検証済みの最新の委任を取り出す。保存先で期限と退会状態を再検証する間はロックを保持しない。
func (p *preparation) flightAuth(work *flight) http.Header {
	p.mu.Lock()
	defer p.mu.Unlock()
	return work.auth.Clone()
}

// generate は同じキーを獲得した後に再確認して、すでに完了した準備を再合成しない。
func (p *preparation) generate(ctx context.Context, work *flight, ep episode, in preparationRequest, item part) {
	defer work.cancel()
	grouped := false
	defer func() {
		if !grouped {
			p.completeFlight(item.Identity, work)
		}
	}()
	select {
	case p.slots <- struct{}{}:
		defer func() { <-p.slots }()
	case <-ctx.Done():
		work.err = ctx.Err()
		return
	}

	// 合成枠の取得前に別の処理が同じ資産を保存している場合がある。
	p.mu.Lock()
	epoch := p.finished
	p.mu.Unlock()
	current, err := p.store.plan(ctx, p.flightAuth(work), ep, in.Voice)
	if err != nil {
		work.err = err
		return
	}
	position := partPosition(current.Parts, item.Segment, item.Index)
	if current.Revision != in.Revision || position == -1 || current.Parts[position].Identity != item.Identity {
		work.err = &failure{409, "SOURCE_REVISION_CONFLICT", false}
		return
	}
	if current.Parts[position].Ready || in.actor > 0 && current.Parts[position].joinedReady {
		work.result.disposition = "ready"
		return
	}

	// 枠の待機と計画の取得中に先行要求が失敗・中断した場合は新しく接収しない。
	if in.overlap != nil && !p.canOverlap(in.overlap) {
		work.err = readAheadUnavailable()
		return
	}
	// 現在版の先頭が未準備の場合だけ、クライアントが希望した連続区間を同じ枠で受け付ける。
	if engine, ok := p.speech.(batchSynthesizer); ok {
		candidates := playbackCandidates(ep, in, current.Parts[position:])
		if len(candidates) > 1 {
			members := p.reserveBatch(ctx, epoch, work, candidates, in)
			if len(members) == 0 {
				// 競合中の別キーによる単独合成を防ぎ、次の照会で保存済みの範囲を再評価する。
				work.err = &failure{http.StatusConflict, "NOVEL_SHARED_TTS_PENDING", true}
				return
			}
			grouped = true
			p.synthesizeBatch(ctx, engine, ep, in, candidates, members)
			return
		}
	}

	// 対象外の音声と単独の区間は従来どおり一件だけを処理する。
	input := speechInput(work, item, in)
	ctx, stop, err := p.submissionContext(ctx, in, []part{item}, []synthesisRequest{input})
	if err != nil {
		work.err = err
		return
	}
	defer stop()
	audio, err := p.speech.opus(ctx, input)
	p.storeSynthesis(ctx, work, ep, in, item, audio, err, input.providerReady)
}

// speechInput は区間単位で優先度・冪等性・通知先を保持する。
func speechInput(work *flight, item part, in preparationRequest) synthesisRequest {
	var release func()
	if work.playback != nil {
		release = sync.OnceFunc(func() { close(work.playback.ready) })
	}

	return synthesisRequest{
		identity: item.Identity, text: item.Text, voice: in.Voice,
		playback: in.actor > 0 && in.poll,
		bufferMs: in.BufferMs, attempt: in.Attempt, promote: work.promotion, providerReady: release,
	}
}

// storeSynthesis は単独・一括のどちらでも一文ごとに権限と音声を再検証して保存する。
func (p *preparation) storeSynthesis(
	ctx context.Context, work *flight, ep episode, in preparationRequest, item part,
	audio opusSynthesis, err error, release func(),
) {
	if err == nil {
		// 旧 TTS では検証可能な Opus を受け取ってから R2 保存と次の合成を重ねる。
		if release != nil && ctx.Err() == nil {
			if _, valid := narration.OpusDuration(audio.data); valid {
				release()
			}
		}

		// 合成中に最初の委任が失効し得るため、計画時の認証情報を持ち越さない。
		auth := p.flightAuth(work)
		if store, ok := p.store.(playbackUploader); ok && in.actor > 0 {
			work.result.verified, err = store.uploadVerified(ctx, auth, ep, in.Revision, in.Voice, item, audio.data)
		} else {
			err = p.store.upload(ctx, auth, ep, in.Revision, in.Voice, item, audio.data)
		}
	}
	work.err = err
	work.result.disposition = "generated"
	work.result.fresh = audio.fresh && err == nil
}
