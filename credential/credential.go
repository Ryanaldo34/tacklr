// Package credential is how Tacklr reaches its users' credentials without
// storing one: the agent host's source of them (Credentials), and a lapsed
// one (Expired). It links only the standard library and the link's wire
// types.
package credential

import (
	"context"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// ErrExpired is a user's credential that expired, or that its source
// refused and could not refresh. It is what an expiry Is; only an
// *Expired, which names the credentials, makes a session wait for them.
var ErrExpired = fault.ErrAuthExpired

// Expired is the user credentials that lapsed, by name (Credential.Name).
// It is ErrExpired, and plain data a session's event and status carry.
type Expired = fault.Expired

// Credential is one access token of a session's user: Name is how
// Credentials finds it (a folder's is its binding's name, so two folders
// of one provider are two accounts; an MCP server's is mcp:<server>), and
// Provider is who issued it, for telemetry. Tacklr never stores or logs
// one.
type Credential = agenthost.Credential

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
