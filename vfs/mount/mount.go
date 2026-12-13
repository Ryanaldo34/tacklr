// Package mount is how a host names a cloud folder for a session to mount:
// the binding and the parameter names providers read. It is a contract the
// SDK, the engine and the supervisor share: data only, with no imports.
package mount

// Binding is one user-owned cloud folder under /workspace/<alias>. Alias
// is params["name"], the folder's name and the name of its credential.
// Provider is the bind kind (gdrive, msgraph). Writable is opt-in; the Go
// zero value stays read-only. It holds no secret.
type Binding struct {
	Provider string            `json:"provider"`
	Params   map[string]string `json:"params,omitempty"`
	Writable bool              `json:"writable,omitempty"`
}

// WorkspacePoint is the only top-level mount. Backends live at
// /workspace/<name> via Tree(At(...)).
const WorkspacePoint = "/workspace"

// ProviderGoogleDrive is the bind kind for Drive.
// ProviderMicrosoft is the bind kind for OneDrive and SharePoint libraries.
// ProviderHost is the bind kind of a filesystem the agent host serves,
// which ParamFilesystem names; the agent host reads its other params.
const (
	ProviderGoogleDrive = "gdrive"
	ProviderMicrosoft   = "msgraph"
	ProviderHost        = "host"
	ParamFilesystem     = "filesystem"
	ParamFolderID       = "folderId"
	ParamName           = "name"
	ParamDriveID        = "driveId"
	ParamItemID         = "itemId"
	ParamSiteID         = "siteId"
)

// Alias is the binding's folder name under /workspace: its name parameter.
func (b Binding) Alias() string {
	return b.Params[ParamName]
}
