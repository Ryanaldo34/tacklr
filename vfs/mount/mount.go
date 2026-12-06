// Package mount is how a host names a cloud folder for a session to mount:
// the binding, the credentials of its user, and the parameter names
// providers read.
package mount

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
)

// ErrAuthExpired is a user's credential that expired, or that its source
// refused and could not refresh. The sources, the sandbox and the harness
// share it: a session whose step ends with it waits until the host renews
// the credentials.
var ErrAuthExpired = errors.New("auth expired")

// Expired is the user credentials that lapsed, by name (Credential.Name).
// It is ErrAuthExpired, and plain data a session's event and status carry.
type Expired struct {
	Credentials []string `json:"credentials,omitempty"`
}

func (e *Expired) Error() string {
	return fmt.Sprintf("%s: credentials %v", ErrAuthExpired, e.Credentials)
}

func (e *Expired) Is(target error) bool { return target == ErrAuthExpired }

// Credential is one access token of a session's user: Name is how
// Credentials finds it (a folder's is its binding's name, Alias, so two
// folders of one provider are two accounts; an MCP server's is
// mcp:<server>), and Provider is who issued it, for
// telemetry. Tacklr never stores or logs one.
type Credential struct {
	Name, Provider, Token string
	ExpiresAt             time.Time
}

// Credentials is the host's source of its users' credentials, by the id of
// a session tree's root: a specialist's session and a job use their root's.
// Get is the credential name, ErrAuthExpired when the user has none.
// Refresh is a new credential for stale, which a source refused or which
// expires soon; ErrAuthExpired when the user must reconnect. Any other
// error is transient.
type Credentials interface {
	Get(ctx context.Context, session, name string) (Credential, error)
	Refresh(ctx context.Context, session string, stale Credential) (Credential, error)
}

// Binding is one user-owned cloud folder under /workspace/<alias>.
// Alias is params["name"] or a leftover single-segment Point (not
// /workspace), and the name of the folder's credential. Provider is the
// bind kind (gdrive, msgraph). Writable is opt-in; the Go zero value stays
// read-only. It holds no secret.
type Binding struct {
	Provider string            `json:"provider"`
	Point    string            `json:"point,omitempty"`
	Params   map[string]string `json:"params,omitempty"`
	Writable bool              `json:"writable,omitempty"`
}

// WorkspacePoint is the only top-level mount. Backends live at
// /workspace/<name> via Tree(At(...)).
const WorkspacePoint = "/workspace"

// ProviderGoogleDrive is the bind kind for Drive.
// ProviderMicrosoft is the bind kind for OneDrive and SharePoint libraries.
const (
	ProviderGoogleDrive = "gdrive"
	ProviderMicrosoft   = "msgraph"
	ParamFolderID       = "folderId"
	ParamName           = "name"
	ParamDriveID        = "driveId"
	ParamItemID         = "itemId"
	ParamSiteID         = "siteId"
	// ParamAccount selects a Microsoft account kind on a bind ("organization" or "personal").
	ParamAccount = "account"
)

// Alias is the binding's folder name under /workspace: its name parameter,
// else its absolute point without the leading "/" ("/contracts" is
// contracts). It is "" when the binding has neither.
func (b Binding) Alias() string {
	if name := strings.TrimSpace(b.Params[ParamName]); name != "" {
		return name
	}
	point := strings.TrimSpace(b.Point)
	if !path.IsAbs(point) {
		return ""
	}
	return strings.TrimPrefix(path.Clean(point), "/")
}
