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

// Callers that find a token near expiry share one refresh and all get the
// fresh token, also a caller that waits for the refresh another caller
// runs. A caller that waits stops when its own context ends.
func TestTokenHolder_proactiveRefreshCoalescesConcurrentCallers(t *testing.T) {
	t.Parallel()
	// Arrange
	holder := vfs.NewTokenHolder(mount.Credential{
		Token:     "expiring",
		ExpiresAt: time.Now().Add(10 * time.Second),
	})
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	holder.SetRefresh(func(context.Context) (mount.Credential, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return mount.Credential{
			Token:     "fresh",
			ExpiresAt: time.Now().Add(time.Hour),
		}, nil
	})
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
	if got := holder.Current().Token; got != "fresh" {
		t.Fatalf("token = %q", got)
	}
}

// TestTokenHolder_aTokenNearExpiryRefreshesBeforeItIsSent: a token with
// no expiry, or far from it, is sent as is, and one about to expire is
// refreshed first. No token, or one about to expire that cannot refresh,
// is expired.
func TestTokenHolder_aTokenNearExpiryRefreshesBeforeItIsSent(t *testing.T) {
	t.Parallel()
	soon := time.Now().Add(10 * time.Second)
	fresh := func(context.Context) (mount.Credential, error) {
		return mount.Credential{Token: "fresh", ExpiresAt: time.Now().Add(time.Hour)}, nil
	}
	for name, c := range map[string]struct {
		cred    mount.Credential
		refresh vfs.TokenRefreshFunc
		want    string
		wantErr error
	}{
		"a token with no expiry is sent as is":    {cred: mount.Credential{Token: "t"}, refresh: fresh, want: "t"},
		"a token far from expiry is sent as is":   {cred: mount.Credential{Token: "t", ExpiresAt: time.Now().Add(time.Hour)}, refresh: fresh, want: "t"},
		"a token about to expire refreshes first": {cred: mount.Credential{Token: "t", ExpiresAt: soon}, refresh: fresh, want: "fresh"},
		"a token about to expire with no refresh": {cred: mount.Credential{Token: "t", ExpiresAt: soon}, wantErr: vfs.ErrAuthExpired},
		"no token is expired":                     {refresh: fresh, wantErr: vfs.ErrAuthExpired},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			holder := vfs.NewTokenHolder(c.cred)
			holder.SetRefresh(c.refresh)

			got, err := holder.Token(t.Context())

			if got != c.want || !errors.Is(err, c.wantErr) {
				t.Fatalf("token = %q %v, want %q %v", got, err, c.want, c.wantErr)
			}
		})
	}
}

// TestTokenHolder_aRefreshInstallsAValidTokenOrIsExpired: a refresh of
// the current token installs the token the refresh func returns, and a
// refresh of a token another caller already replaced keeps the current
// one. No refresh func, a refresh that fails or returns no token is
// expired and keeps the old token, and an ended context is its error.
func TestTokenHolder_aRefreshInstallsAValidTokenOrIsExpired(t *testing.T) {
	t.Parallel()
	errDown := errors.New("client down")
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for name, c := range map[string]struct {
		ctx     context.Context
		stale   string
		refresh vfs.TokenRefreshFunc
		want    string
		wantErr []error
	}{
		"the current token is replaced": {stale: "old", refresh: returns(mount.Credential{Token: "new"}, nil), want: "new"},
		"a replaced token is kept":      {stale: "older", refresh: returns(mount.Credential{Token: "new"}, nil), want: "old"},
		"no refresh func is expired":    {stale: "old", want: "old", wantErr: []error{vfs.ErrAuthExpired}},
		"a failed refresh is expired":   {stale: "old", refresh: returns(mount.Credential{}, errDown), want: "old", wantErr: []error{vfs.ErrAuthExpired, errDown}},
		"no new token is expired":       {stale: "old", refresh: returns(mount.Credential{Token: "  "}, nil), want: "old", wantErr: []error{vfs.ErrAuthExpired}},
		"an ended context ends it":      {ctx: canceled, stale: "old", refresh: returns(mount.Credential{Token: "new"}, nil), want: "old", wantErr: []error{context.Canceled}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			holder := vfs.NewTokenHolder(mount.Credential{Token: "old"})
			holder.SetRefresh(c.refresh)
			ctx := cmp.Or(c.ctx, t.Context())

			err := holder.Refresh(ctx, c.stale)

			for _, want := range c.wantErr {
				if !errors.Is(err, want) {
					t.Fatalf("refresh = %v, want %v", err, want)
				}
			}
			if (err == nil) != (c.wantErr == nil) || holder.Current().Token != c.want {
				t.Fatalf("refresh = %v with token %q, want %q", err, holder.Current().Token, c.want)
			}
		})
	}
}

func returns(cred mount.Credential, err error) vfs.TokenRefreshFunc {
	return func(context.Context) (mount.Credential, error) { return cred, err }
}

// TestRequest_holderRefreshesThroughTheRequestsRefresh: a request's holder
// gets a new token of its binding from Refresh; without Refresh it keeps
// the binding's token and cannot refresh.
func TestRequest_holderRefreshesThroughTheRequestsRefresh(t *testing.T) {
	t.Parallel()
	binding := mount.Binding{Provider: mount.ProviderGoogleDrive, Auth: mount.Credential{Token: "stale"}}
	var asked mount.Binding
	refreshing := vfs.Request{Refresh: func(_ context.Context, b mount.Binding) (mount.Credential, error) {
		asked = b
		return mount.Credential{Token: "fresh"}, nil
	}}.Holder(binding)
	fixed := vfs.Request{}.Holder(binding)

	refreshErr := refreshing.Refresh(t.Context(), "stale")
	fixedErr := fixed.Refresh(t.Context(), "stale")

	if refreshErr != nil || refreshing.Current().Token != "fresh" || asked.Provider != mount.ProviderGoogleDrive {
		t.Fatalf("refresh = %v, token %q, asked for %+v; want fresh for the binding", refreshErr, refreshing.Current().Token, asked)
	}
	if !errors.Is(fixedErr, vfs.ErrAuthExpired) || fixed.Current().Token != "stale" {
		t.Fatalf("refresh without Refresh = %v, token %q; want ErrAuthExpired and the binding's token", fixedErr, fixed.Current().Token)
	}
}
