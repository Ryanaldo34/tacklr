// Package credential is how Tacklr reaches its users' credentials without
// storing one: the host's source of them (Credentials), a lapsed one
// (Expired), and the live token of one credential (Holder). It links only
// the standard library.
package credential

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrExpired is a user's credential that expired, or that its source
// refused and could not refresh. It is what an expiry Is; only an
// *Expired, which names the credentials, makes a session wait for them.
var ErrExpired = errors.New("credential expired")

// Expired is the user credentials that lapsed, by name (Credential.Name).
// It is ErrExpired, and plain data a session's event and status carry.
type Expired struct {
	Credentials []string `json:"credentials,omitempty"`
}

// Error is ErrExpired's text with the credentials' names.
func (e *Expired) Error() string {
	return fmt.Sprintf("%s: %v", ErrExpired, e.Credentials)
}

// Is reports whether target is ErrExpired.
func (e *Expired) Is(target error) bool { return target == ErrExpired }

// Named is err, an error of credential name: any ErrExpired as an
// *Expired that names name, any other error as it is.
func Named(name string, err error) error {
	if errors.Is(err, ErrExpired) {
		return &Expired{Credentials: []string{name}}
	}
	return err
}

// Credential is one access token of a session's user: Name is how
// Credentials finds it (a folder's is its binding's name, so two folders
// of one provider are two accounts; an MCP server's is mcp:<server>), and
// Provider is who issued it, for telemetry. Tacklr never stores or logs
// one.
type Credential struct {
	Name, Provider, Token string
	ExpiresAt             time.Time
}

// Credentials is the host's source of its users' credentials, by the id of
// a session tree's root: a specialist's session and a job use their root's.
// Get is the credential name, ErrExpired when the user has none. Refresh
// is a new credential for stale, which a source refused or which expires
// soon; ErrExpired when the user must reconnect. Any other error is
// transient.
type Credentials interface {
	Get(ctx context.Context, session, name string) (Credential, error)
	Refresh(ctx context.Context, session string, stale Credential) (Credential, error)
}
