package credential_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
)

var errDown = errors.New("host down")

var lapsed = &credential.Expired{Credentials: []string{"drive"}}

func holder(store *testcreds.Store) *credential.Holder {
	return &credential.Holder{Credentials: store, Session: "s", Name: "drive"}
}

func drive(token string, expiresAt time.Time) credential.Credential {
	return credential.Credential{Name: "drive", Token: token, ExpiresAt: expiresAt}
}

func TestHolderCallersAtOnceShareOneGetAndOneRefresh(t *testing.T) {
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

func TestHolderAFetchItsCallerCancelsLeavesTheWaitersToFetchAgain(t *testing.T) {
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

func TestHolderCallersWaitingForAFailedGetGetItsError(t *testing.T) {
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

func TestHolderRefreshesATokenNearExpiryBeforeItIsSent(t *testing.T) {
	soon := time.Now().Add(10 * time.Second)
	fresh := drive("fresh", time.Now().Add(time.Hour))
	for name, c := range map[string]struct {
		cred    *credential.Credential
		renews  []credential.Credential
		down    bool
		want    string
		wantErr error
	}{
		"a token with no expiry is sent as is":    {cred: new(drive("t", time.Time{})), renews: []credential.Credential{fresh}, want: "t"},
		"a token about to expire refreshes first": {cred: new(drive("t", soon)), renews: []credential.Credential{fresh}, want: "fresh"},
		"a token about to expire with no refresh": {cred: new(drive("t", soon)), wantErr: lapsed},
		"a failed get is its error":               {down: true, wantErr: errDown},
		"a credential the user lacks is expired":  {wantErr: lapsed},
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

			got, err := holder(store).Token(t.Context())

			require.Equal(t, c.wantErr, err)
			require.Equal(t, c.want, got)
		})
	}
}

func TestHolderRefreshInstallsAValidTokenOrIsExpired(t *testing.T) {
	for name, c := range map[string]struct {
		stale   string
		renews  []credential.Credential
		down    bool
		want    string
		wantErr error
	}{
		"the current token is replaced":   {stale: "old", renews: []credential.Credential{drive("new", time.Time{})}, want: "new"},
		"a replaced token is kept":        {stale: "older", renews: []credential.Credential{drive("new", time.Time{})}, want: "old"},
		"a refused refresh is expired":    {stale: "old", want: "old", wantErr: lapsed},
		"a failed refresh is its error":   {stale: "old", down: true, want: "old", wantErr: errDown},
		"no new token is expired":         {stale: "old", renews: []credential.Credential{drive("  ", time.Time{})}, want: "old", wantErr: lapsed},
		"an expired new token is expired": {stale: "old", renews: []credential.Credential{drive("new", time.Now().Add(-time.Second))}, want: "old", wantErr: lapsed},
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
			require.Equal(t, c.wantErr, err)
			require.Equal(t, c.want, got)
		})
	}
}

func TestHolderWithNoCredentialsFailsAsAConfigurationError(t *testing.T) {
	h := &credential.Holder{Session: "s", Name: "drive"}

	_, err := h.Token(t.Context())

	require.ErrorContains(t, err, "drive has no source")
}
