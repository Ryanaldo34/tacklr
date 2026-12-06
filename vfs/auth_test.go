package vfs_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// now is the clock of every holder in these tests.
var now = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func holder(c mount.Credentials) *vfs.TokenHolder {
	return &vfs.TokenHolder{Credentials: c, Session: "s", Name: "gdrive", Now: func() time.Time { return now }}
}

// creds is a host's credential source: it gets cred, and refreshes with
// refresh.
type creds struct {
	cred    mount.Credential
	getErr  error
	refresh func(context.Context) (mount.Credential, error)
}

func (c creds) Get(context.Context, string, string) (mount.Credential, error) {
	return c.cred, c.getErr
}

func (c creds) Refresh(ctx context.Context, _ string, _ mount.Credential) (mount.Credential, error) {
	if c.refresh == nil {
		return mount.Credential{}, vfs.ErrAuthExpired
	}
	return c.refresh(ctx)
}

// TestTokenHolder_concurrentCallersShareOneRefresh: callers that find a
// token near expiry at once share one refresh and all get the fresh
// token; a caller that waits for it stops when its own context ends.
func TestTokenHolder_concurrentCallersShareOneRefresh(t *testing.T) {
	t.Parallel()
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	h := holder(creds{cred: mount.Credential{Token: "expiring", ExpiresAt: now.Add(10 * time.Second)}, refresh: func(context.Context) (mount.Credential, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return mount.Credential{Token: "fresh", ExpiresAt: now.Add(time.Hour)}, nil
	}})
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	const readers = 8
	tokens := make(chan string, readers)
	var wg sync.WaitGroup
	for range readers {
		wg.Go(func() {
			token, _ := h.Token(t.Context())
			tokens <- token
		})
	}
	<-started

	waitErr := h.Refresh(canceled, "expiring")

	close(release)
	wg.Wait()
	close(tokens)

	require.ErrorIs(t, waitErr, context.Canceled)
	for token := range tokens {
		require.Equal(t, "fresh", token)
	}
	require.Equal(t, int32(1), calls.Load())
}

// TestTokenHolder_callersWaitingForAFailedGetGetItsError: callers that
// get the first token at once share one Get, and its error.
func TestTokenHolder_callersWaitingForAFailedGetGetItsError(t *testing.T) {
	t.Parallel()
	errDown := errors.New("host down")
	release := make(chan struct{})
	h := holder(blockingGet{release: release, err: errDown})
	errs := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := h.Token(t.Context())
			errs <- err
		}()
	}

	close(release)

	require.ErrorIs(t, <-errs, errDown)
	require.ErrorIs(t, <-errs, errDown)
}

// blockingGet is a host whose Get fails with err once release closes.
type blockingGet struct {
	creds
	release chan struct{}
	err     error
}

func (c blockingGet) Get(context.Context, string, string) (mount.Credential, error) {
	<-c.release
	return mount.Credential{}, c.err
}

// TestTokenHolder_aTokenNearExpiryRefreshesBeforeItIsSent: the token the
// host's Credentials gets is sent as is when it has no expiry or is far
// from it, and one about to expire is refreshed first. No credential, or
// one about to expire that cannot refresh, is expired; Get's other errors
// are its own.
func TestTokenHolder_aTokenNearExpiryRefreshesBeforeItIsSent(t *testing.T) {
	t.Parallel()
	errDown := errors.New("host down")
	soon := now.Add(10 * time.Second)
	fresh := func(context.Context) (mount.Credential, error) {
		return mount.Credential{Token: "fresh", ExpiresAt: now.Add(time.Hour)}, nil
	}
	for name, c := range map[string]struct {
		creds   mount.Credentials
		want    string
		wantErr error
	}{
		"a token with no expiry is sent as is":    {creds: creds{cred: mount.Credential{Token: "t"}, refresh: fresh}, want: "t"},
		"a token far from expiry is sent as is":   {creds: creds{cred: mount.Credential{Token: "t", ExpiresAt: now.Add(time.Hour)}, refresh: fresh}, want: "t"},
		"a token about to expire refreshes first": {creds: creds{cred: mount.Credential{Token: "t", ExpiresAt: soon}, refresh: fresh}, want: "fresh"},
		"a token about to expire with no refresh": {creds: creds{cred: mount.Credential{Token: "t", ExpiresAt: soon}}, wantErr: vfs.ErrAuthExpired},
		"no token is expired":                     {creds: creds{refresh: fresh}, wantErr: vfs.ErrAuthExpired},
		"no credentials is expired":               {wantErr: vfs.ErrAuthExpired},
		"a failed get is its error":               {creds: creds{getErr: errDown}, wantErr: errDown},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := holder(c.creds).Token(t.Context())

			if got != c.want || !errors.Is(err, c.wantErr) {
				t.Fatalf("token = %q %v, want %q %v", got, err, c.want, c.wantErr)
			}
		})
	}
}

// TestTokenHolder_aRefreshInstallsAValidTokenOrIsExpired: a refresh of
// the current token installs the token the host's refresh gives, and a
// refresh of a token another caller already replaced keeps the current
// one. A refresh the host refuses, or that gives no token, is expired and
// keeps the old token, and a transient failure is its error.
func TestTokenHolder_aRefreshInstallsAValidTokenOrIsExpired(t *testing.T) {
	t.Parallel()
	errDown := errors.New("host down")
	for name, c := range map[string]struct {
		stale   string
		refresh func(context.Context) (mount.Credential, error)
		want    string
		wantErr error
	}{
		"the current token is replaced":   {stale: "old", refresh: returns(mount.Credential{Token: "new"}, nil), want: "new"},
		"a replaced token is kept":        {stale: "older", refresh: returns(mount.Credential{Token: "new"}, nil), want: "old"},
		"a refused refresh is expired":    {stale: "old", want: "old", wantErr: vfs.ErrAuthExpired},
		"a failed refresh is its error":   {stale: "old", refresh: returns(mount.Credential{}, errDown), want: "old", wantErr: errDown},
		"no new token is expired":         {stale: "old", refresh: returns(mount.Credential{Token: "  "}, nil), want: "old", wantErr: vfs.ErrAuthExpired},
		"an expired new token is expired": {stale: "old", refresh: returns(mount.Credential{Token: "new", ExpiresAt: now}, nil), want: "old", wantErr: vfs.ErrAuthExpired},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := holder(creds{cred: mount.Credential{Token: "old"}, refresh: c.refresh})
			_, _ = h.Token(t.Context())

			err := h.Refresh(t.Context(), c.stale)

			got, _ := h.Token(t.Context())
			if !errors.Is(err, c.wantErr) || (err == nil) != (c.wantErr == nil) || got != c.want {
				t.Fatalf("refresh = %v with token %q, want %q %v", err, got, c.want, c.wantErr)
			}
		})
	}
}

func returns(cred mount.Credential, err error) func(context.Context) (mount.Credential, error) {
	return func(context.Context) (mount.Credential, error) { return cred, err }
}
