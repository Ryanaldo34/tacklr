package vfs_test

import (
	"cmp"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/vfs/mount"

	"github.com/ryanaldo34/tacklr/vfs"
)

// waitCtx is a context that reports when a caller first waits on Done, so a
// test can end it while that caller waits.
type waitCtx struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *waitCtx) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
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

// Callers that find a token near expiry share one refresh and all get the
// fresh token, also a caller that waits for the refresh another caller
// runs. A caller that waits stops when its own context ends.
func TestTokenHolder_proactiveRefreshCoalescesConcurrentCallers(t *testing.T) {
	t.Parallel()
	// Arrange
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	holder := vfs.NewTokenHolder(creds{cred: mount.Credential{
		Token:     "expiring",
		ExpiresAt: time.Now().Add(10 * time.Second),
	}, refresh: func(context.Context) (mount.Credential, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return mount.Credential{
			Token:     "fresh",
			ExpiresAt: time.Now().Add(time.Hour),
		}, nil
	}}, "s", "gdrive")
	inner, cancel := context.WithCancel(t.Context())
	waiter := &waitCtx{Context: inner, waiting: make(chan struct{})}
	sharer := &waitCtx{Context: t.Context(), waiting: make(chan struct{})}

	// Act
	const readers = 8
	var wg sync.WaitGroup
	errs := make(chan error, readers+1)
	for range readers {
		wg.Go(func() {
			_, err := holder.Token(t.Context())
			errs <- err
		})
	}
	<-started
	waited := make(chan error, 1)
	go func() { waited <- holder.Refresh(waiter, "expiring") }()
	<-waiter.waiting
	cancel()
	waitErr := <-waited
	wg.Go(func() {
		_, err := holder.Token(sharer)
		errs <- err
	})
	<-sharer.waiting
	close(release)
	wg.Wait()
	close(errs)

	// Assert
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if !errors.Is(waitErr, context.Canceled) {
		t.Fatalf("a waiter whose context ends = %v, want context.Canceled", waitErr)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("refresh calls = %d", got)
	}
	if got, _ := holder.Token(t.Context()); got != "fresh" {
		t.Fatalf("token = %q", got)
	}
}

// TestTokenHolder_aTokenNearExpiryRefreshesBeforeItIsSent: the token the
// host's Credentials gets is sent as is when it has no expiry or is far
// from it, and one about to expire is refreshed first. No credential, or
// one about to expire that cannot refresh, is expired; Get's other errors
// are its own.
func TestTokenHolder_aTokenNearExpiryRefreshesBeforeItIsSent(t *testing.T) {
	t.Parallel()
	errDown := errors.New("host down")
	soon := time.Now().Add(10 * time.Second)
	fresh := func(context.Context) (mount.Credential, error) {
		return mount.Credential{Token: "fresh", ExpiresAt: time.Now().Add(time.Hour)}, nil
	}
	for name, c := range map[string]struct {
		creds   mount.Credentials
		want    string
		wantErr error
	}{
		"a token with no expiry is sent as is":    {creds: creds{cred: mount.Credential{Token: "t"}, refresh: fresh}, want: "t"},
		"a token far from expiry is sent as is":   {creds: creds{cred: mount.Credential{Token: "t", ExpiresAt: time.Now().Add(time.Hour)}, refresh: fresh}, want: "t"},
		"a token about to expire refreshes first": {creds: creds{cred: mount.Credential{Token: "t", ExpiresAt: soon}, refresh: fresh}, want: "fresh"},
		"a token about to expire with no refresh": {creds: creds{cred: mount.Credential{Token: "t", ExpiresAt: soon}}, wantErr: vfs.ErrAuthExpired},
		"no token is expired":                     {creds: creds{refresh: fresh}, wantErr: vfs.ErrAuthExpired},
		"no credentials is expired":               {wantErr: vfs.ErrAuthExpired},
		"a failed get is its error":               {creds: creds{getErr: errDown}, wantErr: errDown},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			holder := vfs.NewTokenHolder(c.creds, "s", "gdrive")

			got, err := holder.Token(t.Context())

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
// keeps the old token; a transient failure is its error, and an ended
// context is its error.
func TestTokenHolder_aRefreshInstallsAValidTokenOrIsExpired(t *testing.T) {
	t.Parallel()
	errDown := errors.New("host down")
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for name, c := range map[string]struct {
		ctx     context.Context
		stale   string
		refresh func(context.Context) (mount.Credential, error)
		want    string
		wantErr error
	}{
		"the current token is replaced": {stale: "old", refresh: returns(mount.Credential{Token: "new"}, nil), want: "new"},
		"a replaced token is kept":      {stale: "older", refresh: returns(mount.Credential{Token: "new"}, nil), want: "old"},
		"a refused refresh is expired":  {stale: "old", want: "old", wantErr: vfs.ErrAuthExpired},
		"a failed refresh is its error": {stale: "old", refresh: returns(mount.Credential{}, errDown), want: "old", wantErr: errDown},
		"no new token is expired":       {stale: "old", refresh: returns(mount.Credential{Token: "  "}, nil), want: "old", wantErr: vfs.ErrAuthExpired},
		"an ended context ends it":      {ctx: canceled, stale: "old", refresh: returns(mount.Credential{Token: "new"}, nil), want: "old", wantErr: context.Canceled},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			holder := vfs.NewTokenHolder(creds{cred: mount.Credential{Token: "old"}, refresh: c.refresh}, "s", "gdrive")
			_, _ = holder.Token(t.Context())
			ctx := cmp.Or(c.ctx, t.Context())

			err := holder.Refresh(ctx, c.stale)

			got, _ := holder.Token(t.Context())
			if !errors.Is(err, c.wantErr) || (err == nil) != (c.wantErr == nil) || got != c.want {
				t.Fatalf("refresh = %v with token %q, want %q %v", err, got, c.want, c.wantErr)
			}
		})
	}
}

// TestTokenHolder_noCredentialsNeverRefreshes: a holder with no host
// Credentials has no token to refresh.
func TestTokenHolder_noCredentialsNeverRefreshes(t *testing.T) {
	t.Parallel()
	holder := vfs.NewTokenHolder(nil, "s", "gdrive")

	err := holder.Refresh(t.Context(), "")

	if !errors.Is(err, vfs.ErrAuthExpired) {
		t.Fatalf("refresh = %v, want ErrAuthExpired", err)
	}
}

func returns(cred mount.Credential, err error) func(context.Context) (mount.Credential, error) {
	return func(context.Context) (mount.Credential, error) { return cred, err }
}
