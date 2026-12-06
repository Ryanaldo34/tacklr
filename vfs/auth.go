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
// which every folder mount of the credential shares: it gets it from
// Credentials for Session (the id of its tree's root) by Name, and
// refreshes it there before it expires and after a source refused it. Tree
// builds one for each bound member. Now is its clock.
type TokenHolder struct {
	Credentials   mount.Credentials
	Session, Name string
	Now           func() time.Time

	mu       sync.Mutex
	cred     mount.Credential
	inFlight chan struct{}
	err      error
}

// DefaultTokenRefreshSkew refreshes a short-lived token before its hard expiry.
const DefaultTokenRefreshSkew = time.Minute

// Token is the token to send: the credential Credentials gets the first
// time, refreshed first when it expires within DefaultTokenRefreshSkew. A
// zero ExpiresAt never refreshes here, only after a 401 (Refresh). No
// credential, or a failed refresh, is ErrAuthExpired; Get's other errors
// and an ended ctx are returned as they are. Callers that get or refresh
// at once share one call to Credentials.
func (h *TokenHolder) Token(ctx context.Context) (string, error) {
	cred, err := h.replace(ctx, "", false)
	if err != nil {
		return "", err
	}
	if cred.ExpiresAt.IsZero() || cred.ExpiresAt.Sub(h.Now()) > DefaultTokenRefreshSkew {
		return cred.Token, nil
	}
	if cred, err = h.replace(ctx, cred.Token, true); err != nil {
		return "", err
	}
	return cred.Token, nil
}

// Refresh gets a new credential from Credentials when stale is still the
// current token; otherwise another caller already replaced it. No
// Credentials, a refresh that is ErrAuthExpired, or a new token that is
// empty or expired is ErrAuthExpired; Refresh's other errors and an ended
// ctx are returned as they are.
func (h *TokenHolder) Refresh(ctx context.Context, stale string) error {
	_, err := h.replace(ctx, stale, true)
	return err
}

// replace returns the current credential once it is not stale: when it
// still is, one caller fetches a new one (a Refresh of the stale one, or a
// Get when there is none yet) and the others wait for it.
func (h *TokenHolder) replace(ctx context.Context, stale string, refresh bool) (mount.Credential, error) {
	h.mu.Lock()
	for h.inFlight != nil {
		done := h.inFlight
		h.mu.Unlock()
		select {
		case <-ctx.Done():
			return mount.Credential{}, ctx.Err()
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
		return mount.Credential{}, ErrAuthExpired
	}
	done, old := make(chan struct{}), h.cred
	h.inFlight = done
	h.mu.Unlock()

	var cred mount.Credential
	var err error
	if refresh {
		cred, err = h.Credentials.Refresh(ctx, h.Session, old)
	} else {
		cred, err = h.Credentials.Get(ctx, h.Session, h.Name)
	}
	if err == nil && (strings.TrimSpace(cred.Token) == "" || (refresh && !cred.ExpiresAt.IsZero() && !cred.ExpiresAt.After(h.Now()))) {
		err = ErrAuthExpired
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if err == nil {
		h.cred = cred
	}
	h.err, h.inFlight = err, nil
	close(done)
	return h.cred, err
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
