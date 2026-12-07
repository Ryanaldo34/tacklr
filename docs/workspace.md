# Workspace

The workspace is the agent's file system: one tree under `/workspace`, built from the sources you choose. The agent sees only virtual paths, such as `/workspace/work/main.go`. It never sees host paths, bucket names, other sessions, or credentials.

The workspace is a `vfs` tree that your sandbox supervisor opens on the sandbox host (package `sandbox/supervisor`). The agent works on it with `run_command`: bash scripts in a Firecracker microVM. The session runtime never opens the tree, and the VM never holds a credential.

## Build a workspace

Give your supervisor the tree in `supervisor.Config.Workspace`. Each `vfs.At` mounts one source as a directory under `/workspace`:

```go
sup, err := supervisor.New(supervisor.Config{
	Firecracker: "/usr/libexec/tacklr-sandbox/firecracker", // the files of make sandbox-image
	Kernel:      "/usr/lib/tacklr-sandbox/vmlinux",
	Rootfs:      "/usr/lib/tacklr-sandbox/rootfs.ext4",
	TLS:         serverTLS,
	Workspace: vfs.Tree(
		vfs.At("work", vfs.S3(awss3.API{Client: s3Client}, "acme-work")),
		vfs.At("docs", vfs.S3(awss3.API{Client: s3Client}, "acme-docs")).ReadOnly(),
	).WithCodecs(adapters.Codecs()...), // Word and Excel files read as text
})
```

Then list the supervisor in your agent host's `Sandbox`: its address, and in PEM the CA that verifies it and the client certificate and key the engine dials it with (`ServerName` defaults to the address's host). The engine builds its client from the first supervisor, and the agent host's agents and specialists get `run_command`, unless they disable it. The session's first `run_command` starts its worker with the session ID. Each call sends its own bindings, and the supervisor opens the tree with them on the first call and again whenever they change. A call whose worker ends fails, and the next call starts a new worker. Each run is one side effect of its call, which never runs again on its own: its script may have written to the workspace. A call that runs again after a crash gets the run's recorded output back.

A member's option: `.ReadOnly()` refuses writes. A member with a binding in the turn takes writes only when its binding is `Writable`. The root, `/workspace` and each member's own directory hold the members: a change to them is `ErrPermission`.

## Sources

| Source | Package | Notes |
|---|---|---|
| `vfs.Local(dir)` | `vfs` | A directory that every session shares. Paths cannot leave it. |
| `vfs.S3(api, bucket)` | `vfs/awss3` for `api` | An S3 bucket, or a prefix of it. |
| `vfs.Blob(api, container)` | `vfs/azureblob` for `api` | An Azure Blob container. |
| `vfs.Drive(base, client)` | `vfs` | A user's Google Drive, with native Docs and Sheets. |
| `vfs.Graph(base, client)` | `vfs` | A user's OneDrive or a SharePoint library. |
| `vfs.Git(repo)` | `vfs` | A clone of a git remote on the sandbox host's disk. |

`vfs.Local` is a directory on the sandbox host, so its files stay on that host. A `vfs.Git` checkout is a cache of its remote on the sandbox host: the first run of a session on a host clones, later runs there reuse the checkout as the agent left it, and another host clones again, so only what is on the remote lasts. The S3 and Azure Blob adapters are in their own packages, so a supervisor links a cloud SDK only when it uses it. The Google and Microsoft adapters use the REST APIs over `net/http` and link no vendor SDK.

## Users' own folders

Google Drive and Microsoft 365 folders belong to the user. Your backend holds the user's tokens: it runs OAuth (or takes the user's delegated token from your identity provider) and keeps the tokens in its own store. Tacklr is not an OAuth client, and never stores a token.

A binding names the folder, and holds no secret. Send bindings in `session.Prompt.Auth` (or `session.Resume.Auth`):

```go
err := sessions.Prompt(ctx, id, session.Prompt{
	Text: "Summarize the spec",
	Auth: session.AuthContext{Bindings: []mount.Binding{{
		Provider: mount.ProviderGoogleDrive,
		Params:   map[string]string{mount.ParamName: "drive", mount.ParamFolderID: folderID},
	}}},
})
```

`mount.ParamName` is the directory name under `/workspace`. A binding with the same name replaces the earlier one, and `AuthContext.Drop` removes folders by name or provider. A change applies from that prompt on.

The supervisor holds no credentials. A folder's tree asks the session runtime for its token on the worker's stream, and the engine asks your agent host's `Credentials` (see [Sessions in production](session.md#credentials)) for the root of the session's tree; the session runtime sends the supervisor only the session's id and the bindings. A token reaches the sandbox host only for the folder that uses it, and never the VM. In your supervisor's `Workspace`, mount each folder a user may bind at its name:

```go
Workspace: vfs.Tree(
	vfs.At("work", vfs.Local("/srv/tacklr/work")),
	vfs.At("drive", vfs.Drive("", nil)),
	vfs.At("sharepoint", vfs.Graph("", nil)),
),
```

A member is bound when a binding's name is the member's name, and a Drive or Graph member refuses a binding of another provider. `vfs.Tree` gives a bound member a `credential.Holder` of the credentials the supervisor asks the session runtime for, named by the member's name, so two folders of one provider can be two accounts. A Drive or Graph member with no binding in the turn is not mounted. A tree that cannot open because a folder's credential expired ends the run with a `*credential.Expired` naming it.

The holder gets the token with `Get` on the first request, and refreshes it with `Refresh` a minute before it expires and after the source refuses it, in place: a script that runs on goes on with the new token. Each get and refresh is a `host_hook` span of the engine and a span of the agent host in the trace of the run (see [Telemetry](telemetry.md)).

When a token cannot be refreshed (`Refresh` is `credential.ErrExpired`), or the source refuses the refreshed one too, the source fails with a `*credential.Expired` naming the folder. In the sandbox, the file operation fails with `EKEYEXPIRED`, the supervisor stops the script at the first one, and `run_command` fails with a `*credential.Expired` naming the folders. `run_command` never runs a script again on its own: the session waits for the credentials until you call `Engine.Renewed`, or a `Prompt` or `Resume` comes, and the call runs again. See [Sessions in production](session.md#credentials).

| Provider | Read-only scopes | Writable scopes | Parameters |
|---|---|---|---|
| Google Drive | `drive.readonly`, `documents.readonly`, `spreadsheets.readonly` | `drive`, `documents`, `spreadsheets` | `folderId` (empty: My Drive) |
| Microsoft Graph | `Files.Read` | `Files.ReadWrite` | `driveId`, else `siteId`, else the user's own drive; `itemId` (empty: the drive root) |

A SharePoint library also needs `Sites.Read.All` or `Sites.ReadWrite.All`.

## How the agent works on files

The agent has one tool for files, `run_command`. A session's first call boots its Firecracker microVM on the sandbox host, which stays up for the session's later calls until the session's harness closes; a call whose VM ends fails, and the next call boots a new one. Each call runs its script with bash in `/workspace`, as an unprivileged user, with native tools (coreutils, git, Python, jq) and no network. The guest mounts `/workspace` over 9P2000.L on a vsock connection, and the supervisor serves it from the tree (`vfs.Files`), so a script reads and writes the sources directly.

- Google Docs, Sheets, Word (`.docx`) and Excel (`.xlsx`) read as their text and cannot be written, moved, or created. Word and Excel need `WithCodecs(adapters.Codecs()...)` on the tree.
- Every other file (text, code, images, any other type) reads and writes as its bytes, with the size the source reports. Reads go to the source at each offset, so a file of any size reads; a write holds the whole file, up to 32 MiB.
- A write goes to the source when the script closes the file, and only the workspace is sure to last from one call to the next. While the supervisor has the tree open, it keeps the size of each document's text for its `Version`, and a Drive member keeps the IDs of the folders it walked.

`run_command` asks no permission on its own. To have the user allow each script, disable it (`BuiltinsDisabled: []string{"run_command"}`) and write your own tool over `CallContext.RunScript` with the middleware you want (see [Tools](tools.md#middleware)). Without a sandbox, the agent has no file access.

## Use the workspace from Go

A `*vfs.MountSession` is the tree for one session. `Route` picks the source of a path, and the file operations are on the route:

```go
ms, err := vfs.Tree(vfs.At("work", vfs.Local("/srv/tacklr/work"))).WithCodecs(adapters.Codecs()...)(ctx, "session-1", vfs.Request{})

note := ms.Route(ctx, "/workspace/work/note.txt")
err = note.WriteFile(ctx, []byte("a\nb\nc\n"))

text, err := ms.Route(ctx, "/workspace/work/spec.docx").ReadText(ctx) // the document's text
```

| `Route` method | Does |
|---|---|
| `ReadFile`, `WriteFile` | Whole files as bytes. |
| `Open` | A `vfs.File` that reads at offsets, with range reads on remote sources. |
| `ReadText` | A document as its text, through the codec of its media type. |
| `Stat`, `ReadDir`, `MkdirAll`, `Remove` | The usual file operations. |

A codec turns a document's bytes into its text:

```go
type Codec interface {
	MediaTypes() []string
	Decode(ctx context.Context, data []byte) (string, error)
}
```

Google Docs and Word files read as HTML, and Google Sheets and Excel files as one `# Sheet: <title>` line for each sheet followed by its rows, with tab-separated cells. Add your own codecs with `WithCodecs`; `vfs.RichText` and `vfs.WorkbookText` write the same text from your own model.

`FileInfo.Version` changes when a file's content changes (an ETag on S3 and Azure Blob, a checksum on Drive, a content tag on Graph), so you can find changed files without reading them.

### Limits

| Limit | Value |
|---|---|
| A whole-file read or write, or a document | 32 MiB (`vfs.MaxReadFileBytes`) |
| The cells of a workbook | 200,000 (`vfs.MaxSheetCells`) |

`Open` reads at offsets, so it has no file size limit.

### Errors

| Error | Means |
|---|---|
| `vfs.ErrNotExist` | The file does not exist. |
| `vfs.ErrNotMounted` | The path is not under a mount. |
| `vfs.ErrReadOnly` | The mount is read-only. |
| `vfs.ErrTooLarge` | The file is over the size limit. |
| `vfs.ErrNoCodec` | The file's type has no codec, so it is no document. |
| `vfs.ErrNotEmpty` | A removed directory has entries. |
| `credential.ErrExpired` | The user's token expired and could not be refreshed. The session waits until the host renews it. |
| `vfs.ErrPermission` | The source refused the request. |

Only a user's token is `credential.ErrExpired`. A service credential that S3 or Azure Blob refuses (a 401) is an ordinary error of the call.

## Write a source

A source is a `vfs.Open` function that returns a `vfs.Provider`:

```go
type Provider interface {
	Stat(ctx context.Context, name string) (FileInfo, error)
	Open(ctx context.Context, name string) (File, error)
	Put(ctx context.Context, name string, data []byte) error
	ReadDir(ctx context.Context, name string) ([]DirEntry, error)
	Remove(ctx context.Context, name string) error
	MkdirAll(ctx context.Context, name string) error
}
```

A `File` has `ReadAt(ctx, p, off)`, `Close` and `Stat() FileInfo`. A directory with entries does not remove: `Remove` returns `vfs.ErrNotEmpty`. `Stat` must set `FileInfo.MediaType` on files, and should set `Version`. Your `Open` checks that the root is a directory it can reach. Keep your clients and credentials in the `Open` closure, not in the mount, so they never reach the session's log.
