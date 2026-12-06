package vfs

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ryanaldo34/tacklr/internal/rest"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Microsoft account kinds for Graph / ParamAccount.
// Organization (SharePoint / OneDrive for Business) is the default.
const (
	AccountOrganization = "organization"
	AccountPersonal     = "personal"
)

// TokenHolder is the live token of one credential of a session's user,
// which every folder mount of the credential shares: it gets it from the
// host's Credentials for the session (the id of its tree's root), and
// refreshes it there before it expires and after a source refused it.
type TokenHolder struct {
	creds         mount.Credentials
	session, name string

	mu          sync.Mutex
	cred        mount.Credential
	refreshing  bool
	refreshDone chan struct{}
	refreshErr  error
}

// DefaultTokenRefreshSkew refreshes a short-lived token before its hard expiry.
const DefaultTokenRefreshSkew = time.Minute

// NewTokenHolder returns the holder of credential name of session, which
// creds gives and refreshes. A nil creds has no credential.
func NewTokenHolder(creds mount.Credentials, session, name string) *TokenHolder {
	return &TokenHolder{creds: creds, session: session, name: name}
}

// Token is the token to send: the credential creds gets the first time,
// refreshed first when it expires within DefaultTokenRefreshSkew. A zero
// ExpiresAt never refreshes here, only after a 401 (Refresh). No
// credential, or a failed refresh, is ErrAuthExpired; Get's other errors
// and an ended ctx are returned as they are.
func (h *TokenHolder) Token(ctx context.Context) (string, error) {
	h.mu.Lock()
	cred := h.cred
	h.mu.Unlock()
	if cred.Token == "" {
		if h.creds == nil {
			return "", ErrAuthExpired
		}
		got, err := h.creds.Get(ctx, h.session, h.name)
		if err != nil {
			return "", err
		}
		if strings.TrimSpace(got.Token) == "" {
			return "", ErrAuthExpired
		}
		h.mu.Lock()
		h.cred, cred = got, got
		h.mu.Unlock()
	}
	if cred.ExpiresAt.IsZero() || time.Until(cred.ExpiresAt) > DefaultTokenRefreshSkew {
		return cred.Token, nil
	}
	if err := h.Refresh(ctx, cred.Token); err != nil {
		return "", err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cred.Token, nil
}

// Refresh gets a new credential from creds when stale is still the
// current token; otherwise another caller already replaced it. Callers
// that refresh the same token at once share one refresh. No creds, a
// refresh that is ErrAuthExpired, or a new token that is empty or expired
// is ErrAuthExpired; Refresh's other errors and an ended ctx are returned
// as they are.
func (h *TokenHolder) Refresh(ctx context.Context, stale string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	h.mu.Lock()
	if h.cred.Token != stale {
		h.mu.Unlock()
		return nil
	}
	if h.refreshing {
		done := h.refreshDone
		h.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.refreshErr
		}
	}
	if h.creds == nil {
		h.mu.Unlock()
		return ErrAuthExpired
	}
	h.refreshing = true
	h.refreshDone = make(chan struct{})
	done, old := h.refreshDone, h.cred
	h.mu.Unlock()

	cred, err := h.creds.Refresh(ctx, h.session, old)
	if err == nil && (strings.TrimSpace(cred.Token) == "" || (!cred.ExpiresAt.IsZero() && !cred.ExpiresAt.After(time.Now()))) {
		err = ErrAuthExpired
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if err == nil {
		h.cred = cred
	}
	h.refreshErr = err
	h.refreshing = false
	close(done)
	return err
}

// apiClient is a REST API client (Google, Graph) at base (def when base is
// empty) that authenticates with holder, the user's credential: a token
// the API refuses even once refreshed is ErrAuthExpired, and any other
// error reply its StatusErr.
func apiClient(holder *TokenHolder, base, def string, httpClient *http.Client) rest.Client {
	return rest.Client{
		Base:    cmp.Or(base, def),
		HTTP:    cmp.Or(httpClient, http.DefaultClient),
		Token:   holder.Token,
		Refresh: holder.Refresh,
		MapError: func(e *rest.Error) error {
			if e.Code == http.StatusUnauthorized {
				return fmt.Errorf("%w: %w", ErrAuthExpired, e)
			}
			return StatusErr(e.Code, e)
		},
	}
}
