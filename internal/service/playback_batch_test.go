package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"translacat/novel/internal/narration"
)

// batchFixture は一つの再生要求で四文の候補を渡す。合成本文はサーバーの計画からだけ得る。
func batchFixture() (preparationRequest, *fixtureStore) {
	return preparationRequest{Revision: "rev1", Voice: fixtureVoice, poll: true, actor: 12, batchNext: []string{"b", "c", "d"}}, prepFixture(false)
}

// TestBatchCandidates は一文単位の保存境界、対象外の要求と文字数制約を検査する。
func TestBatchCandidates(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*preparationRequest, []part)
		want   int
	}{
		{"all", func(*preparationRequest, []part) {}, 4},
		{"ready", func(_ *preparationRequest, p []part) { p[2].Ready = true }, 2},
		{"joined ready", func(_ *preparationRequest, p []part) { p[1].joinedReady = true }, 1},
		{"multipart", func(_ *preparationRequest, p []part) { p[2].Segment = "b"; p[2].Index = 1 }, 1},
		{"skip", func(r *preparationRequest, _ []part) { r.batchNext = []string{"c", "d"} }, 1},
		{"uncertain", func(_ *preparationRequest, p []part) { p[2].Text = "other" }, 2},
		{"repeated", func(_ *preparationRequest, p []part) { p[2] = p[0]; p[2].Segment = "c" }, 2},
		{"unrequested", func(r *preparationRequest, _ []part) { r.batchNext = nil }, 0},
		{"legacy", func(r *preparationRequest, _ []part) { r.poll = false }, 0},
		{"other voice", func(r *preparationRequest, _ []part) { r.Voice = "marin" }, 0},
		{"direct retry", func(r *preparationRequest, _ []part) { r.Attempt = 1 }, 0},
		{"no owner", func(r *preparationRequest, _ []part) { r.actor = 0 }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in, store := batchFixture()
			tc.change(&in, store.current.Parts)
			selected := playbackCandidates(fixtureEpisode, in, store.current.Parts)
			if len(selected) != tc.want {
				t.Fatalf("selected %d, want %d", len(selected), tc.want)
			}
		})
	}
}

// TestBatchSpeechLimits は文の境界が変わる文字数・改行と発声のない区間を確認する。
func TestBatchSpeechLimits(t *testing.T) {
	for _, tc := range []struct {
		first, second string
		count         int
	}{
		{strings.Repeat("𠮷", 40), strings.Repeat("い", 84), 2},
		{strings.Repeat("あ", 40), strings.Repeat("い", 85), 1},
		{strings.Repeat("あ", 82), strings.Repeat("い", 26), 1},
		{strings.Repeat("あ", 60), strings.Repeat("い", 59), 2},
		{"一文目。", "……", 1},
		{"一文目。", "――", 1},
		{"一文目。", "2", 2},
		{"一文目。", "二行\n第三行", 1},
	} {
		// 生成 ID を本番準拠で再計算し、ハッシュ違反による除外とは区別する。
		in, store := batchFixture()
		for i, text := range []string{tc.first, tc.second} {
			p := &store.current.Parts[i]
			p.Text = text
			p.TextHash = hash(text)
			p.Identity = hash(fixtureEpisode.sourceKey() + "|shared-audio|ja|0|" + p.TextHash +
				"|" + fixtureVoice + "-v1|" + preparedModel + "|opus-24k-v1")
		}
		got := playbackCandidates(fixtureEpisode, in, store.current.Parts[:2])
		if len(got) != tc.count {
			t.Fatalf("got %d want %d for %q %q", len(got), tc.count, tc.first, tc.second)
		}
	}

	// ヒントの許可は原文再生だけで、重複や上限超過では一件も予約しない。
	zero := 0
	req := nativePlayback{Segment: "a", Attempt: &zero, Voice: fixtureVoice, Language: "ja", BatchNext: []string{"b", "c", "d", "e", "f", "g", "h"}}
	if !req.validBatchHint() {
		t.Fatal("valid request rejected")
	}
	for _, ids := range [][]string{{"a"}, {"b", "b"}, {"b/"}, {"b", "c", "d", "e", "f", "g", "h", "i"}} {
		req.BatchNext = ids
		if req.validBatchHint() {
			t.Fatal("bad hint accepted")
		}
	}
	req.BatchNext = []string{"b"}
	req.Language = "ko"
	if req.validBatchHint() {
		t.Fatal("translation grouped")
	}
}

// TestBatchReadAheadTarget は先行準備時だけ短いまとまりを避け、改行込みの上限を保持する。
func TestBatchReadAheadTarget(t *testing.T) {
	for _, tc := range []struct {
		lengths       []int
		normal, ahead int
	}{
		{[]int{22, 64, 14, 29}, 2, 3},
		{[]int{29, 11, 70, 16}, 3, 3},
		{[]int{22, 64, 13, 27}, 2, 3},
		{[]int{50, 75}, 1, 1},
	} {
		// 本文と ID を一緒に更新し、実測した文字数順に候補を作る。
		in, store := batchFixture()
		parts := store.current.Parts[:len(tc.lengths)]
		for i, count := range tc.lengths {
			p := &parts[i]
			p.Text = strings.Repeat("あ", count)
			p.TextHash = hash(p.Text)
			p.Identity = hash(fixtureEpisode.sourceKey() + "|shared-audio|ja|0|" + p.TextHash +
				"|" + fixtureVoice + "-v1|" + preparedModel + "|opus-24k-v1")
		}

		// 直前の文を確認していない通常の要求では従来通り 90 文字を目標にする。
		normal := playbackCandidates(fixtureEpisode, in, parts)
		in.previous = "verified"
		ahead := playbackCandidates(fixtureEpisode, in, parts)
		if len(normal) != tc.normal || len(ahead) != tc.ahead {
			t.Fatalf("%v normal=%d ahead=%d, want %d and %d", tc.lengths, len(normal), len(ahead), tc.normal, tc.ahead)
		}
	}
}

type batchSpeech struct {
	fixtureSpeech
	sent       [][]synthesisRequest
	firstDelay time.Duration
	broken     int
	cancelled  int32
}

// submitBatch は一回の受付で異なる完了時刻、部分失敗、取消を再現する。
func (s *batchSpeech) submitBatch(ctx context.Context, inputs []synthesisRequest) ([]awaitAudio, error) {
	s.sent = append(s.sent, inputs)
	res := make([]awaitAudio, len(inputs))
	for i, input := range inputs {
		res[i] = func() (opusSynthesis, error) {
			select {
			case <-ctx.Done():
				atomic.AddInt32(&s.cancelled, 1)
				return opusSynthesis{}, ctx.Err()
			case <-time.After(s.firstDelay + time.Second*time.Duration(i)):
			}
			if s.broken == i+1 {
				return opusSynthesis{}, errors.New("bad clip")
			}
			input.providerReady()
			return opusSynthesis{data: []byte(input.text), fresh: true}, nil
		}
	}
	return res, nil
}

// TestBatchJoinAndSeek は一回の受付、先頭の早期応答、途中へのシークと同じ文の再利用を確認する。
func TestBatchJoinAndSeek(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, store := batchFixture()
		parts := append([]part(nil), store.current.Parts...)
		speech := &batchSpeech{firstDelay: 4 * time.Second}
		n := &nativeNovel{preparer: newPreparation(t.Context(), store, speech), audioStore: &verifiedRows{}}
		p := n.preparer
		first, follow, seek := make(chan error, 1), make(chan error, 1), make(chan error, 1)
		request := func(in preparationRequest, i int, res chan error) {
			a, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, parts[i])
			if err == nil && (!a.fresh || a.batchSize != 4 || a.batchPosition != i+1 || a.batchCharacters != 19) {
				err = errors.New("wrong batch receipt")
			}
			res <- err
		}
		go request(in, 0, first)
		synctest.Wait()

		// 先行作業の解放と同時に条件付き後続を発行し、別ユーザーも三文目へ移動する。
		go func(in preparationRequest) {
			if err := n.awaitPlayback(t.Context(), &in, parts[0], parts[1]); err != nil {
				follow <- err
				return
			}
			request(in, 1, follow)
		}(in)
		other := in
		other.actor = 45
		go request(other, 2, seek)
		time.Sleep(4100 * time.Millisecond)
		synctest.Wait()
		if len(first) != 1 || len(follow) != 0 || len(seek) != 0 || len(store.uploads) != 1 {
			t.Fatal("serialized response")
		}
		for _, result := range []chan error{first, follow, seek} {
			if err := <-result; err != nil {
				t.Fatal(err)
			}
		}
		if _, err := p.awaitExisting(t.Context(), parts[3].Identity); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		// 同じ文で単独要求と一括要求の冪等キーを取り違えず、既存の結果へ戻れる。
		if len(speech.sent) != 1 || len(speech.sent[0]) != 4 || len(speech.called) != 0 || len(store.uploads) != 4 ||
			len(p.pending) != 0 || len(p.slots) != 0 {
			t.Fatal("duplicate synthesis or leaked work")
		}
		for i, input := range speech.sent[0] {
			if input.identity == parts[i].Identity || input.text != parts[i].Text || input.promote != nil {
				t.Fatal("unsafe identity or order")
			}
		}
		again, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, parts[1])
		if err != nil || again.disposition != "ready" || len(speech.sent) != 1 || len(speech.called) != 0 {
			t.Fatal("replay synthesized")
		}
	})
}

// TestBatchDelayedRejoin は中間応答後の通信が 4 秒を超えても同じ一括合成に戻れることを確認する。
func TestBatchDelayedRejoin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, store := batchFixture()
		speech := &batchSpeech{firstDelay: 48 * time.Second}
		p := newPreparation(t.Context(), store, speech)
		item := store.current.Parts[0]

		// 4.12 秒後の再照会と、さらに遅い再照会で古いタイマーが作業を中止しないことを確認する。
		for _, gap := range []time.Duration{4120 * time.Millisecond, 6500 * time.Millisecond} {
			_, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, item)
			var pending *failure
			if !errors.As(err, &pending) || pending.code != "NOVEL_SHARED_TTS_PENDING" {
				t.Fatalf("poll = %v", err)
			}
			time.Sleep(gap)
			synctest.Wait()
			if speech.cancelled != 0 || len(p.pending) != 4 {
				t.Fatalf("gap=%v cancelled=%d pending=%d", gap, speech.cancelled, len(p.pending))
			}
		}

		// 再接続回数にかかわらず全区間を一度だけ確定する。
		got, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, item)
		if err != nil || got.batchSize != 4 || !got.fresh {
			t.Fatalf("result=%+v err=%v", got, err)
		}
		time.Sleep(4 * time.Second)
		synctest.Wait()
		if len(speech.sent) != 1 || len(speech.called) != 0 || len(store.uploads) != 4 || len(p.pending) != 0 {
			t.Fatal("duplicate or incomplete batch")
		}
	})
}

// TestBatchReconnectDeadline は再照会時に 180 秒の絶対期限を延長しないことを確認する。
func TestBatchReconnectDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, store := batchFixture()
		speech := &batchSpeech{firstDelay: playbackTimeout + 5*time.Second}
		p := newPreparation(t.Context(), store, speech)
		item := store.current.Parts[0]
		start := time.Now()

		// 各 18 秒の応答後に 11 秒を費やしても同じ受付に合流する。
		for range 6 {
			_, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, item)
			var pending *failure
			if !errors.As(err, &pending) || pending.code != "NOVEL_SHARED_TTS_PENDING" {
				t.Fatalf("poll = %v", err)
			}
			time.Sleep(11 * time.Second)
		}

		_, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, item)
		synctest.Wait()
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != playbackTimeout ||
			len(speech.sent) != 1 || speech.cancelled != 4 || len(p.pending) != 0 || len(store.uploads) != 0 {
			t.Fatalf("err=%v elapsed=%v attempts=%d cancelled=%d", err, time.Since(start), len(speech.sent), speech.cancelled)
		}
	})
}

// TestBatchCancelledReceipt は再読込で返った取消済みの受付をポーリングせず、明示的な再試行と区別する。
func TestBatchCancelledReceipt(t *testing.T) {
	in, store := batchFixture()
	client := &ttsClient{}
	job := ttsJob{State: "cancelled", Format: "opus", ID: fixtureTTSID}
	_, _, err := client.awaitChunk(t.Context(), "same-key", ttsJobRequest{}, nil, nil, job, time.Now())
	var terminal *failure
	if !errors.As(err, &terminal) || terminal.status != 503 ||
		terminal.code != "NOVEL_SHARED_TTS_JOB_TERMINAL" || !terminal.retryable {
		t.Fatalf("cancelled job = %v", err)
	}

	// 利用者が再試行した場合だけその一文の試行番号を使い、元の一括要求を再送しない。
	speech := &batchSpeech{}
	p := newPreparation(t.Context(), store, speech)
	in.Attempt = 1
	_, err = p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, store.current.Parts[0])
	if err != nil || len(speech.sent) != 0 || len(speech.called) != 1 ||
		speech.called[0] != store.current.Parts[0].Text || len(store.uploads) != 1 {
		t.Fatalf("explicit retry err=%v batches=%d calls=%d", err, len(speech.sent), len(speech.called))
	}
}

// TestBatchPollAndCancel は再照会の猶予と接続の消失を区別し、停止時に委任を残さない。
func TestBatchPollAndCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, store := batchFixture()
		parts := store.current.Parts
		speech := &batchSpeech{firstDelay: 40 * time.Second}
		p := newPreparation(t.Context(), store, speech)
		_, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, parts[0])
		var pending *failure
		if !errors.As(err, &pending) || pending.code != "NOVEL_SHARED_TTS_PENDING" {
			t.Fatalf("poll = %v", err)
		}

		// 二文目を聴く人が残っていれば先頭の再接続期限を過ぎても停止しない。
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { _, err := p.obtain(ctx, fixtureAuth(), fixtureEpisode, in, parts[1]); done <- err }()
		time.Sleep(13 * time.Second)
		synctest.Wait()
		if len(speech.sent) != 1 || speech.cancelled != 0 {
			t.Fatal("premature cancellation")
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		time.Sleep(299 * time.Millisecond)
		synctest.Wait()
		if len(p.pending) != 4 || speech.cancelled != 0 {
			t.Fatal("explicit cancellation grace lost")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if len(p.pending) != 0 || speech.cancelled != 4 || len(store.uploads) > 0 {
			t.Fatal("cancelled work leaked")
		}
	})
}

// TestBatchContinuation は先行音声の持ち主が再接続中でも、受付済みの後続作業に再合流する。
func TestBatchContinuation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, store := batchFixture()
		in.batchNext = []string{"c", "d"}
		a, b := store.current.Parts[0], store.current.Parts[1]
		speech := &batchSpeech{firstDelay: 20 * time.Second}
		p := newPreparation(t.Context(), store, speech)
		n := &nativeNovel{preparer: p, audioStore: &verifiedRows{}}
		lead := &flight{owner: in.actor, done: make(chan struct{}), playback: &playbackFlight{
			segment: a.Segment, revision: in.Revision, ready: make(chan struct{}), listeners: 1,
		}}
		p.pending[a.Identity] = lead
		first := in
		go func() {
			time.Sleep(13 * time.Second)
			close(lead.playback.ready)
		}()
		if err := n.awaitPlayback(t.Context(), &first, a, b); err != nil {
			t.Fatal(err)
		}
		_, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, first, b)
		var pending *failure
		if !errors.As(err, &pending) || pending.code != "NOVEL_SHARED_TTS_PENDING" {
			t.Fatalf("poll = %v", err)
		}

		// 先行の再接続が遅れ、保存完了も後続の再接続期限を超える状況を再現する。
		lead.playback.listeners = 0
		time.Sleep(2 * time.Second)
		go func() {
			time.Sleep(12 * time.Second)
			p.completeFlight(a.Identity, lead)
		}()
		start := time.Now()
		if err := n.awaitPlayback(t.Context(), &in, a, b); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if time.Since(start) != 0 || speech.cancelled != 0 {
			t.Fatalf("rejoin delayed=%v cancelled=%d", time.Since(start), speech.cancelled)
		}
		audio, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, b)
		if err != nil || audio.batchSize != 3 || len(speech.sent) != 1 || len(speech.called) != 0 {
			t.Fatalf("unexpected second synthesis: %v", err)
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if len(store.uploads) != 3 || len(p.pending) != 0 {
			t.Fatal("reserved clips not stored")
		}
	})
}

// TestBatchCollision は先行グループの後片付け中に、同じ先頭だけを別キーで単独合成しない。
func TestBatchCollision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, store := batchFixture()
		speech := &batchSpeech{}
		p := newPreparation(t.Context(), store, speech)
		a, b := store.current.Parts[0], store.current.Parts[1]
		other := &flight{done: make(chan struct{}), playback: &playbackFlight{
			segment: b.Segment, revision: in.Revision, previous: a.Identity,
		}}
		p.pending[b.Identity] = other
		_, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, a)
		var pending *failure
		if !errors.As(err, &pending) || pending.code != "NOVEL_SHARED_TTS_PENDING" ||
			len(speech.sent) != 0 || len(speech.called) != 0 {
			t.Fatalf("conflict err=%v batches=%d singles=%d", err, len(speech.sent), len(speech.called))
		}
	})
}

// TestBatchPartialFailure は他の確定分を保存しても失敗した区間を READY にしない。
func TestBatchPartialFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, store := batchFixture()
		speech := &batchSpeech{firstDelay: time.Second, broken: 2}
		p := newPreparation(t.Context(), store, speech)
		first, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, store.current.Parts[0])
		if err != nil || !first.fresh {
			t.Fatal(err)
		}
		if found, err := p.awaitExisting(t.Context(), store.current.Parts[1].Identity); !found || err == nil {
			t.Fatal("failed clip hidden")
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()

		sort.Strings(store.uploads)
		if strings.Join(store.uploads, ",") != "a,c,d" || store.current.Parts[1].Ready || len(speech.sent) != 1 ||
			len(speech.called) != 0 {
			t.Fatal("bad clip was committed or resubmitted")
		}
	})
}

type joinedRows struct {
	narration.Store
	rows map[string]nativeAsset
}

// Get は個別音声と結合音声の永続キーが交差しないことを確認する。
func (s joinedRows) Get(_ context.Context, id string) (nativeAsset, error) {
	if row, ok := s.rows[id]; ok {
		return row, nil
	}
	return nativeAsset{}, narration.ErrAssetMissing
}

// TestJoinedPlaybackIdentity は再起動・再生位置・版変更・通常音声優先を確認する。
func TestJoinedPlaybackIdentity(t *testing.T) {
	in, store := batchFixture()
	p := store.current.Parts[1]
	data := []byte("joined")
	joined := p.joinedKey(in.Revision)
	rows := joinedRows{rows: map[string]nativeAsset{
		joined: {State: "READY", Key: "joined", Checksum: hash(string(data)), Bytes: len(data)},
	}}
	n := &nativeNovel{audioStore: rows, objects: &verifiedObjects{data: data}}
	found, got, err := n.playbackAsset(t.Context(), p, in.Revision)
	if err != nil || found.Key != "joined" || !bytes.Equal(got, data) {
		t.Fatal("ordinary replay missed joined clip")
	}

	// 他の位置や別版には流用せず、元の単独音声があれば優先する。
	alias := p
	alias.Segment = "another"
	if _, _, err := n.playbackAsset(t.Context(), alias, in.Revision); err == nil {
		t.Fatal("different position reused clip")
	}
	if _, _, err := n.playbackAsset(t.Context(), p, "new"); err == nil {
		t.Fatal("different revision reused clip")
	}
	rows.rows[p.Identity] = nativeAsset{State: "READY", Key: "original", Checksum: hash(string(data)), Bytes: len(data)}
	if row, _, err := n.playbackAsset(t.Context(), p, in.Revision); err != nil || row.Key != "original" {
		t.Fatal("legacy audio lost priority")
	}
}

// TestBatchReceiptValidation は長さ・ID・キー・順序に不備がある応答を個別再送せず拒否する。
func TestBatchReceiptValidation(t *testing.T) {
	for _, tc := range []string{"duplicate", "order", "count", "format", "unavailable"} {
		t.Run(tc, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != http.MethodPost || r.URL.Path != ttsJobsPath+"/batch" || r.Header.Get("Authorization") != "Bearer "+fixtureTTSToken {
					t.Error("unexpected endpoint")
				}
				var request ttsBatchRequest
				if json.NewDecoder(r.Body).Decode(&request) != nil || len(request.Items) != 2 {
					t.Error("invalid payload")
					return
				}
				reply := []map[string]any{
					{"key": request.Items[0].Key, "job_id": fixtureTTSID, "format": "opus", "state": "queued"},
					{"key": request.Items[1].Key, "job_id": strings.Repeat("a", 32), "format": "opus", "state": "queued"},
				}
				switch tc {
				case "duplicate":
					reply[0]["job_id"] = reply[1]["job_id"]
				case "order":
					reply[0], reply[1] = reply[1], reply[0]
				case "count":
					reply = reply[:1]
				case "format":
					reply[0]["format"] = "wav"
				case "unavailable":
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"items": reply})
			}))
			defer server.Close()

			origin, _ := url.Parse(server.URL)
			client := &ttsClient{origin: origin, client: server.Client(), token: fixtureTTSToken}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			_, err := client.submitBatch(ctx, []synthesisRequest{{identity: hash("a")}, {identity: hash("b")}})
			// 明示された 503 だけは同じ一括受付を二度まで再送し、他の不正応答は再送しない。
			want := int32(1)
			if tc == "unavailable" {
				want = 3
			}
			if err == nil || calls.Load() != want {
				t.Fatalf("unsafe replay err=%v count=%d", err, calls.Load())
			}
		})
	}
}

// TestBatchStatusGate は選択中の先頭だけを照会し、一時障害を同じ ID の GET で回復する。
func TestBatchStatusGate(t *testing.T) {
	var posts, checks, followers, reading, peak, stops atomic.Int32
	leader := strings.Repeat("a", 32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			posts.Add(1)
			var request ttsBatchRequest
			if r.URL.Path != ttsJobsPath+"/batch" || json.NewDecoder(r.Body).Decode(&request) != nil {
				t.Error("unexpected submission")
				return
			}
			reply := make([]map[string]any, len(request.Items))
			for i, item := range request.Items {
				id := strings.Repeat(string(rune('a'+i)), 32)
				reply[i] = map[string]any{"key": item.Key, "job_id": id, "format": "opus", "state": "queued"}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": reply})
		case http.MethodGet:
			inFlight := reading.Add(1)
			defer reading.Add(-1)
			if old := peak.Load(); inFlight > old {
				peak.CompareAndSwap(old, inFlight)
			}
			id := strings.TrimPrefix(r.URL.Path, ttsJobsPath+"/")
			if id == leader {
				switch checks.Add(1) {
				case 1:
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				case 2:
					_ = json.NewEncoder(w).Encode(ttsJob{ID: leader, Format: "opus", State: "running", ProviderReady: true})
					return
				}
			} else {
				if checks.Load() < 2 {
					t.Error("follower polled before provider release")
				}
				followers.Add(1)
			}
			time.Sleep(25 * time.Millisecond)
			_ = json.NewEncoder(w).Encode(ttsJob{ID: id, Format: "opus", State: "failed"})
		case http.MethodDelete:
			stops.Add(1)
		}
	}))
	defer server.Close()
	origin, _ := url.Parse(server.URL)
	client := &ttsClient{origin: origin, client: server.Client(), token: fixtureTTSToken}
	parts := []synthesisRequest{{identity: "aa"}, {identity: "bb"}, {identity: "cc"}, {identity: "dd"}}

	// 受付直後の明示中止では、照会待ちの ID も既知のものだけを漏れなく停止する。
	for _, stop := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		results, err := client.submitBatch(ctx, parts)
		if err != nil {
			t.Fatal(err)
		}
		if stop {
			cancel()
		}
		done := make(chan error, len(results))
		for _, result := range results {
			go func() { _, err := result(); done <- err }()
		}
		for range results {
			var terminal *failure
			err := <-done
			if stop && !errors.Is(err, context.Canceled) ||
				!stop && (!errors.As(err, &terminal) || terminal.code != "NOVEL_SHARED_TTS_JOB_TERMINAL") {
				t.Fatalf("stop=%v err=%v", stop, err)
			}
		}
	}
	if posts.Load() != 2 || checks.Load() != 3 || followers.Load() != 3 || peak.Load() > 2 || stops.Load() != 4 {
		t.Fatalf("posts=%d checks=%d followers=%d peak=%d stops=%d",
			posts.Load(), checks.Load(), followers.Load(), peak.Load(), stops.Load())
	}
}

// TestBatchScopeGuard は同じ単独キーでも別の文脈へ結合結果を返さないことを確認する。
func TestBatchScopeGuard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, store := batchFixture()
		speech := &batchSpeech{firstDelay: time.Second}
		p := newPreparation(t.Context(), store, speech)
		parts := append([]part(nil), store.current.Parts...)
		result := make(chan error, 1)
		go func() { _, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, parts[0]); result <- err }()
		synctest.Wait()

		// 先頭と後続の両方が予約されても別の位置と別の版からは合流できない。
		wrong := make(chan error, 2)
		alias := parts[0]
		alias.Segment = "alias"
		go func() { _, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, in, alias); wrong <- err }()
		other := in
		other.Revision = "another"
		go func() { _, err := p.obtain(t.Context(), fixtureAuth(), fixtureEpisode, other, parts[1]); wrong <- err }()
		synctest.Wait()
		if p.pending[parts[0].Identity].waiters != 1 || p.pending[parts[1].Identity].waiters != 0 {
			t.Fatal("foreign waiter attached")
		}
		for range 2 {
			var pending *failure
			if err := <-wrong; !errors.As(err, &pending) || pending.code != "NOVEL_SHARED_TTS_PENDING" {
				t.Errorf("out-of-context result %v", err)
			}
		}
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		_, _ = p.awaitExisting(t.Context(), parts[3].Identity)
	})
}
