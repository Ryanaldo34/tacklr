package vfs

import (
	"cmp"
	"context"
	"errors"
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

// TokenRefreshFunc fetches a new access token (IdP or host callback).
type TokenRefreshFunc func(ctx context.Context) (mount.Credential, error)

// TokenHolder is the live access token for one (session, provider).
// All folder mounts for that pair share the same holder. Refresh updates every mount.
type TokenHolder struct {
	mu          sync.Mutex
	cred        mount.Credential
	refresh     TokenRefreshFunc
	refreshing  bool
	refreshDone chan struct{}
	refreshErr  error
}

// DefaultTokenRefreshSkew refreshes a short-lived token before its hard expiry.
const DefaultTokenRefreshSkew = time.Minute

// NewTokenHolder returns a holder with the initial credential.
func NewTokenHolder(c mount.Credential) *TokenHolder {
	return &TokenHolder{cred: c}
}

// Current returns a copy of the credential. Token is present; callers must not log it.
func (h *TokenHolder) Current() mount.Credential {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cred
}

// SetRefresh installs the optional client token callback used after a 401.
func (h *TokenHolder) SetRefresh(fn TokenRefreshFunc) {
	h.mu.Lock()
	h.refresh = fn
	h.mu.Unlock()
}

// Token is the token to send, refreshed first when it expires within
// DefaultTokenRefreshSkew. A zero ExpiresAt never refreshes here, only after
// a 401 (Refresh). No token, or a failed refresh, is ErrAuthExpired; an
// ended ctx is its error.
func (h *TokenHolder) Token(ctx context.Context) (string, error) {
	cred := h.Current()
	if strings.TrimSpace(cred.Token) == "" {
		return "", ErrAuthExpired
	}
	if cred.ExpiresAt.IsZero() || time.Until(cred.ExpiresAt) > DefaultTokenRefreshSkew {
		return cred.Token, nil
	}
	if err := h.Refresh(ctx, cred.Token); err != nil {
		return "", err
	}
	return h.Current().Token, nil
}

// Refresh gets a new token from the refresh func when stale is still the
// current token; otherwise another caller already replaced it. Callers
// that refresh the same token at once share one refresh. No refresh func,
// a failed refresh, or a new token that is empty or expired is
// ErrAuthExpired; an ended ctx is its error.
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
			err := h.refreshErr
			h.mu.Unlock()
			return err
		}
	}
	fn := h.refresh
	if fn == nil {
		h.mu.Unlock()
		return ErrAuthExpired
	}
	h.refreshing = true
	h.refreshDone = make(chan struct{})
	done := h.refreshDone
	h.mu.Unlock()

	cred, err := fn(ctx)
	if err != nil {
		if !errors.Is(err, ErrAuthExpired) {
			err = fmt.Errorf("%w: %w", ErrAuthExpired, err)
		}
	} else if strings.TrimSpace(cred.Token) == "" || (!cred.ExpiresAt.IsZero() && !cred.ExpiresAt.After(time.Now())) {
		err = ErrAuthExpired
	}

	h.mu.Lock()
	if err == nil {
		h.cred = cred
	}
	h.refreshErr = err
	h.refreshing = false
	close(done)
	h.mu.Unlock()
	return err
}

// apiClient is a REST API client (Google, Graph) at base (def when base is
// empty) that authenticates with holder and returns the vfs error mapErr
// gives an error reply.
func apiClient(holder *TokenHolder, base, def string, httpClient *http.Client, mapErr func(*rest.Error) error) rest.Client {
	if holder == nil {
		panic("vfs: an API client requires a TokenHolder")
	}
	return rest.Client{
		Base:     cmp.Or(base, def),
		HTTP:     cmp.Or(httpClient, http.DefaultClient),
		Token:    holder.Token,
		Refresh:  holder.Refresh,
		MapError: mapErr,
	}
}
