package vfs

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// Holder is the live token of one credential of a session's user, which
// every folder mount of the credential shares: it gets it from Credentials
// for Session (the id of its tree's root) by Name, and refreshes it there
// before it expires and after a source refused it. With no Credentials,
// Token and Refresh fail: a host that binds a user's folder must give the
// source of its token.
type Holder struct {
	Credentials   credential.Credentials
	Session, Name string

	mu       sync.Mutex
	cred     credential.Credential
	inFlight chan struct{}
	err      error
}

// DefaultRefreshSkew refreshes a short-lived token before its hard expiry.
const DefaultRefreshSkew = time.Minute

// Token is the token to send: the credential Credentials gets the first
// time, refreshed first when it expires within DefaultRefreshSkew. A zero
// ExpiresAt never refreshes here, only after a 401 (Refresh). No
// credential, or a failed refresh, is a *credential.Expired naming Name; Get's
// other errors and an ended ctx are returned as they are. Callers that get
// or refresh at once share one call to Credentials.
func (h *Holder) Token(ctx context.Context) (string, error) {
	cred, err := h.replace(ctx, "", false)
	if err != nil {
		return "", err
	}
	if cred.ExpiresAt.IsZero() || time.Until(cred.ExpiresAt) > DefaultRefreshSkew {
		return cred.Token, nil
	}
	if cred, err = h.replace(ctx, cred.Token, true); err != nil {
		return "", err
	}
	return cred.Token, nil
}

// Refresh gets a new credential from Credentials when stale is still the
// current token; otherwise another caller already replaced it. A refresh
// that is ErrExpired, or a new token that is empty or expired, is a
// *credential.Expired naming Name; Refresh's other errors and an ended ctx are
// returned as they are.
func (h *Holder) Refresh(ctx context.Context, stale string) error {
	_, err := h.replace(ctx, stale, true)
	return err
}

// replace returns the current credential once it is not stale: when it
// still is, one caller fetches a new one (a Refresh of the stale one, or a
// Get when there is none yet) and the others wait for it. A fetch that
// ends because its caller's ctx ended fails only that caller: the others
// fetch again.
func (h *Holder) replace(ctx context.Context, stale string, refresh bool) (credential.Credential, error) {
	h.mu.Lock()
	for h.inFlight != nil {
		done := h.inFlight
		h.mu.Unlock()
		select {
		case <-ctx.Done():
			return credential.Credential{}, ctx.Err()
		case <-done:
		}
		h.mu.Lock()
		if err := h.err; err != nil {
			cred := h.cred
			h.mu.Unlock()
			return cred, err
		}
	}
	if h.cred.Token != stale || (!refresh && h.cred.Token != "") {
		defer h.mu.Unlock()
		return h.cred, nil
	}
	if h.Credentials == nil {
		h.mu.Unlock()
		return credential.Credential{}, fmt.Errorf("vfs: %s has no source: the host gave no Credentials", h.Name)
	}
	done, old := make(chan struct{}), h.cred
	h.inFlight = done
	h.mu.Unlock()

	var cred credential.Credential
	var err error
	if refresh {
		cred, err = h.Credentials.Refresh(ctx, h.Session, old)
	} else {
		cred, err = h.Credentials.Get(ctx, h.Session, h.Name)
	}
	if err == nil && (strings.TrimSpace(cred.Token) == "" || (refresh && !cred.ExpiresAt.IsZero() && !cred.ExpiresAt.After(time.Now()))) {
		err = credential.ErrExpired
	}
	err = fault.Named(h.Name, err)

	h.mu.Lock()
	defer h.mu.Unlock()
	if err == nil {
		h.cred = cred
	}
	h.err, h.inFlight = err, nil
	if ctx.Err() != nil {
		h.err = nil
	}
	close(done)
	return h.cred, err
}
