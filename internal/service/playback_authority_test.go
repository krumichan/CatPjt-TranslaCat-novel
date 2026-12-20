package service

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"testing"
	"testing/synctest"
	"time"
)

// playbackAuthorityStore は計画時と保存時に本番の委任検証器で所有者と有効期限を再確認する。
type playbackAuthorityStore struct {
	*fixtureStore
	authority nativeGatewayAuthority
	savedBy   int64
}

// plan は合成枠を取得した時点でも、最初の利用者の委任が有効な場合だけ計画を返す。
func (s *playbackAuthorityStore) plan(ctx context.Context, auth http.Header, ep episode, voice string) (plan, error) {
	owner, err := s.authority.Actor(ctx, auth.Get("Authorization"))
	if err != nil {
		return plan{}, err
	}
	if owner != 73 {
		return plan{}, errors.New("wrong plan owner")
	}
	return s.fixtureStore.plan(ctx, fixtureAuth(), ep, voice)
}

// upload は実際の保存境界で署名と期限を検査し、成功した場合だけ保存者を残す。
func (s *playbackAuthorityStore) upload(ctx context.Context, auth http.Header, ep episode, revision, voice string, value part, data []byte) error {
	owner, err := s.authority.Actor(ctx, auth.Get("Authorization"))
	if err != nil {
		return err
	}
	s.savedBy = owner
	return s.fixtureStore.upload(ctx, auth, ep, revision, voice, value, data)
}

// TestPlaybackAuthority は 60 秒の委任期限を超える同一作業で、本人の再接続だけが認証を更新することを確認する。
func TestPlaybackAuthority(t *testing.T) {
	for _, tc := range []struct {
		name      string
		callers   []int64
		queue     bool
		wantSaved bool
	}{
		{"owner refreshes before upload", []int64{73, 73, 74, 74}, false, true},
		{"owner refreshes before plan", []int64{73, 73, 74, 74}, true, true},
		{"other actor cannot replace expired owner", []int64{73, 74, 74, 74}, false, false},
		{"no reconnect retains expiry", []int64{73}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &playbackAuthorityStore{
					fixtureStore: prepFixture(false),
					authority:    nativeGatewayAuthority{syntheticSecret},
				}
				speech := &delayedSpeech{delay: 65 * time.Second}
				p := newPreparation(t.Context(), store, speech)
				item := store.current.Parts[0]

				// 合成枠待ちと音声生成の両方で、先頭の委任だけが期限切れになる時刻まで進める。
				if tc.queue {
					speech.delay = time.Second
					for i := 0; i < cap(p.slots); i++ {
						p.slots <- struct{}{}
					}
					go func() {
						time.Sleep(65 * time.Second)
						<-p.slots
					}()
				}

				var err error
				for i, id := range tc.callers {
					token := syntheticActorJWT("ADMIN", strconv.FormatInt(id, 10), time.Now().Add(time.Minute))
					actor, denied := store.authority.Actor(t.Context(), token)
					if denied != nil {
						t.Fatal(denied)
					}
					auth := http.Header{"Authorization": {token}}
					in := preparationRequest{Revision: "rev1", Voice: fixtureVoice, poll: len(tc.callers) > 1, actor: actor}
					_, err = p.obtain(t.Context(), auth, fixtureEpisode, in, item)
					if i+1 < len(tc.callers) {
						var problem *failure
						if !errors.As(err, &problem) || problem.code != "NOVEL_SHARED_TTS_PENDING" {
							t.Fatalf("expected pending, got %v", err)
						}
					}
				}

				// 他人による上書きや作業の再生成を許さず、失効時は保存しない。
				if len(speech.requests) != 1 {
					t.Fatalf("syntheses = %d, err = %v", len(speech.requests), err)
				}
				if tc.wantSaved {
					if err != nil || store.savedBy != 73 || len(store.uploads) != 1 {
						t.Fatalf("owner save failed: %v, writes = %d", err, len(store.uploads))
					}
					return
				}
				var problem *failure
				if !errors.As(err, &problem) || problem.status != 401 || store.savedBy != 0 || len(store.uploads) != 0 {
					t.Fatalf("expired owner must not save: %v", err)
				}
			})
		})
	}
}
