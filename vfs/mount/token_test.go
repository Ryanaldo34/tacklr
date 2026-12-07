package mount_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

var errDown = errors.New("host down")

func holder(store *testcreds.Store) *mount.TokenHolder {
	return &mount.TokenHolder{Credentials: store, Session: "s", Name: "drive"}
}

func drive(token string, expiresAt time.Time) mount.Credential {
	return mount.Credential{Name: "drive", Token: token, ExpiresAt: expiresAt}
}

func TestTokenHolderCallersAtOnceShareOneGetAndOneRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := testcreds.New(drive("expiring", time.Now().Add(10*time.Second)))
		store.Renews(drive("fresh", time.Now().Add(time.Hour)))
		h := holder(store)
		release := store.Hold()
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		tokens := make(chan string, 8)
		var callers sync.WaitGroup
		for range cap(tokens) {
			callers.Go(func() {
				token, _ := h.Token(t.Context())
				tokens <- token
			})
		}
		synctest.Wait()

		waitErr := h.Refresh(canceled, "expiring")
		release()
		callers.Wait()
		close(tokens)

		require.ErrorIs(t, waitErr, context.Canceled)
		for token := range tokens {
			require.Equal(t, "fresh", token)
		}
		require.Equal(t, []testcreds.Call{{Op: "get", Session: "s", Name: "drive"}, {Op: "refresh", Session: "s", Name: "drive"}}, store.Calls())
	})
}

func TestTokenHolderAFetchItsCallerCancelsLeavesTheWaitersToFetchAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := holder(testcreds.New(drive("t", time.Time{})))
		release := h.Credentials.(*testcreds.Store).Hold()
		first, cancel := context.WithCancel(t.Context())
		firstErr, waited := make(chan error, 1), make(chan string, 1)
		go func() {
			_, err := h.Token(first)
			firstErr <- err
		}()
		synctest.Wait()
		go func() {
			token, _ := h.Token(t.Context())
			waited <- token
		}()
		synctest.Wait()

		cancel()
		synctest.Wait()
		release()

		require.ErrorIs(t, <-firstErr, context.Canceled)
		require.Equal(t, "t", <-waited)
	})
}

func TestTokenHolderCallersWaitingForAFailedGetGetItsError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := testcreds.New()
		store.Fail(errDown)
		h := holder(store)
		release := store.Hold()
		errs := make(chan error, 2)
		for range cap(errs) {
			go func() {
				_, err := h.Token(t.Context())
				errs <- err
			}()
		}
		synctest.Wait()

		release()

		require.ErrorIs(t, <-errs, errDown)
		require.ErrorIs(t, <-errs, errDown)
	})
}

func TestTokenHolderRefreshesATokenNearExpiryBeforeItIsSent(t *testing.T) {
	soon := time.Now().Add(10 * time.Second)
	fresh := drive("fresh", time.Now().Add(time.Hour))
	for name, c := range map[string]struct {
		cred    *mount.Credential
		renews  []mount.Credential
		down    bool
		none    bool
		want    string
		wantErr error
	}{
		"a token with no expiry is sent as is":    {cred: new(drive("t", time.Time{})), renews: []mount.Credential{fresh}, want: "t"},
		"a token far from expiry is sent as is":   {cred: new(drive("t", time.Now().Add(time.Hour))), renews: []mount.Credential{fresh}, want: "t"},
		"a token about to expire refreshes first": {cred: new(drive("t", soon)), renews: []mount.Credential{fresh}, want: "fresh"},
		"a token about to expire with no refresh": {cred: new(drive("t", soon)), wantErr: mount.ErrAuthExpired},
		"an empty token is expired":               {cred: new(drive(" ", time.Time{})), wantErr: mount.ErrAuthExpired},
		"no credential is expired":                {wantErr: mount.ErrAuthExpired},
		"a failed get is its error":               {down: true, wantErr: errDown},
		"no credentials is expired":               {none: true, wantErr: mount.ErrAuthExpired},
	} {
		t.Run(name, func(t *testing.T) {
			store := testcreds.New()
			if c.cred != nil {
				store = testcreds.New(*c.cred)
			}
			for _, r := range c.renews {
				store.Renews(r)
			}
			if c.down {
				store.Fail(errDown)
			}

			h := holder(store)
			if c.none {
				h.Credentials = nil
			}

			got, err := h.Token(t.Context())

			require.ErrorIs(t, err, c.wantErr)
			require.Equal(t, c.want, got)
		})
	}
}

func TestTokenHolderRefreshInstallsAValidTokenOrIsExpired(t *testing.T) {
	for name, c := range map[string]struct {
		stale   string
		renews  []mount.Credential
		down    bool
		want    string
		wantErr error
	}{
		"the current token is replaced":   {stale: "old", renews: []mount.Credential{drive("new", time.Time{})}, want: "new"},
		"a replaced token is kept":        {stale: "older", renews: []mount.Credential{drive("new", time.Time{})}, want: "old"},
		"a refused refresh is expired":    {stale: "old", want: "old", wantErr: mount.ErrAuthExpired},
		"a failed refresh is its error":   {stale: "old", down: true, want: "old", wantErr: errDown},
		"no new token is expired":         {stale: "old", renews: []mount.Credential{drive("  ", time.Time{})}, want: "old", wantErr: mount.ErrAuthExpired},
		"an expired new token is expired": {stale: "old", renews: []mount.Credential{drive("new", time.Now().Add(-time.Second))}, want: "old", wantErr: mount.ErrAuthExpired},
	} {
		t.Run(name, func(t *testing.T) {
			store := testcreds.New(drive("old", time.Time{}))
			for _, r := range c.renews {
				store.Renews(r)
			}
			h := holder(store)
			_, _ = h.Token(t.Context())
			if c.down {
				store.Fail(errDown)
			}

			err := h.Refresh(t.Context(), c.stale)

			store.Fail(nil)
			got, _ := h.Token(t.Context())
			require.ErrorIs(t, err, c.wantErr)
			require.Equal(t, c.want, got)
		})
	}
}
