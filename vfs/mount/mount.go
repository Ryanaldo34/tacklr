// Package mount is how a host names a cloud folder for a session to mount:
// the binding, its credential, and the parameter names providers read.
package mount

import (
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
)

// ErrAuthExpired is a user's credential that expired, or that its source
// refused and could not refresh. The sources, the sandbox and the harness
// share it: a session whose step ends with it waits until the user sends
// new credentials.
var ErrAuthExpired = errors.New("auth expired")

// Expired is the user credentials that lapsed: their providers, and the
// folders under /workspace that hit them. It is ErrAuthExpired, and plain
// data a session's event and status carry.
type Expired struct {
	Providers []string `json:"providers,omitempty"`
	Folders   []string `json:"folders,omitempty"`
}

func (e *Expired) Error() string {
	return fmt.Sprintf("%s: providers %v, folders %v", ErrAuthExpired, e.Providers, e.Folders)
}

func (e *Expired) Is(target error) bool { return target == ErrAuthExpired }

// Credential is a session-scoped access token. Never store this on MountSpec
// or in the ledger's log. A prompt or a resume may carry it to the engine,
// which keeps it sealed with the session's secrets; backends must not
// persist it with recipes.
type Credential struct {
	Token     string    `json:"token,omitempty"`
	ExpiresAt time.Time `json:"expiresAt,omitempty"`
}

// Binding is one user-owned cloud folder under /workspace/<alias>.
// Alias is params["name"] or a leftover single-segment Point (not /workspace).
// Provider is the bind kind (gdrive, msgraph). Writable is opt-in; the Go
// zero value stays read-only.
type Binding struct {
	Provider string            `json:"provider"`
	Point    string            `json:"point,omitempty"`
	Auth     Credential        `json:"auth,omitempty"`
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
