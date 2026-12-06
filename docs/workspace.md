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

Then give the agent `run_command` with a client of the supervisor: `sandbox.RunCommand(sandbox.NewClient(addr, clientTLS))` among `AgentOptions.Tools`. The session's first `run_command` starts its worker with the session ID. Each call sends its own bindings, and the supervisor opens the tree with them on the first call and again whenever they change. A call whose worker ends fails, and the next call starts a new worker. Each run is one side effect of its call, which never runs again on its own: its script may have written to the workspace. A call that runs again after a crash gets the run's recorded output back.

A member's options: `.ReadOnly()` refuses writes, and `.NotIndexed()` keeps its files out of the knowledge store. A member with a binding in the turn takes writes only when its binding is `Writable`. The root, `/workspace` and each member's own directory hold the members: a change to them is `ErrPermission`.

## Sources

| Source | Package | Notes |
|---|---|---|
| `vfs.Local(dir)` | `vfs` | A directory that every session shares. Paths cannot leave it. |
| `vfs.SessionLocal(dir)` | `vfs` | A directory for each session (and each specialist) under `dir`. |
| `vfs.S3(api, bucket)` | `vfs/awss3` for `api` | An S3 bucket, or a prefix of it. |
| `vfs.Blob(api, container)` | `vfs/azureblob` for `api` | An Azure Blob container. |
| `vfs.Drive(holder, base, client)` | `vfs` | A user's Google Drive, with native Docs and Sheets. |
| `vfs.Graph(holder, base, client, account)` | `vfs` | A user's OneDrive or a SharePoint library. |
| `vfs.Union(opens...)` | `vfs` | A read-only merge of several sources, for example skill packs. |

`vfs.Local` and `vfs.SessionLocal` are directories on the sandbox host, so a session's files there stay on that host. The S3 and Azure Blob adapters are in their own packages, so a supervisor links a cloud SDK only when it uses it. The Google and Microsoft adapters use the REST APIs over `net/http` and link no vendor SDK.

## Users' own folders

Google Drive and Microsoft 365 folders belong to the user, so your backend sends the user's credentials: it runs OAuth (or takes the user's delegated token from your identity provider) and sends a short-lived access token with a prompt. Tacklr is not an OAuth client.

A binding names the folder and carries its token. Send bindings in `engine.Prompt.Auth` (or `engine.Resume.Auth`):

```go
err := sessions.Prompt(ctx, id, engine.Prompt{
	Text: "Summarize the spec",
	Auth: session.AuthContext{Bindings: []mount.Binding{{
		Provider: mount.ProviderGoogleDrive,
		Params:   map[string]string{mount.ParamName: "drive", mount.ParamFolderID: folderID},
		Auth:     mount.Credential{Token: accessToken, ExpiresAt: expiry},
	}}},
})
```

`mount.ParamName` is the directory name under `/workspace`. A binding with the same name replaces the earlier one, a binding with only a provider and a token refreshes every folder of that provider, and `AuthContext.Drop` removes folders by name or provider. A change applies from that prompt on.

In your supervisor's `Workspace`, build the member from the turn's binding, with its token holder from `req.Holder`:

```go
func open(ctx context.Context, id string, req vfs.Request) (*vfs.MountSession, error) {
	members := []vfs.Member{vfs.At("work", vfs.SessionLocal("/srv/tacklr/work"))}
	if b, ok := vfs.BindingByName(req.Bindings, "drive"); ok && b.Auth.Token != "" {
		h := req.Holder(b, refreshDrive)
		members = append(members, vfs.At("drive", vfs.Drive(h, "", nil)))
	}
	return vfs.Tree(members...)(ctx, id, req)
}
```

The token is sealed with the session's other credentials in its ledger record. It is never in the session's log entries or its State. The supervisor holds it while the session's worker runs, and it never reaches the VM. See [Sessions in production](session.md#credentials).

`refreshDrive` is your `vfs.TokenRefreshFunc`, for example one that asks your identity provider; the holder calls it when the token is near expiry or refused. Pass nil if you cannot refresh: the token works until it expires. Tacklr stays not an OAuth client. The supervisor keeps no token across runs: the done of a run carries each token a holder made by `req.Holder` refreshed back to the session, which seals it with its credentials, and the next run's bindings carry it.

When a user's token expires and cannot be refreshed, the source fails with `vfs.ErrAuthExpired`. In the sandbox, the file operation fails with `EKEYEXPIRED`, the supervisor stops the script at the first one, and `run_command` fails with an expired error naming the folders and their providers. The session then waits for credentials: the client sends a new token with a `Prompt` or `Resume`, and the call runs again with it. See [Sessions in production](session.md#credentials).

| Provider | Read-only scopes | Writable scopes | Parameters |
|---|---|---|---|
| Google Drive | `drive.readonly`, `documents.readonly`, `spreadsheets.readonly` | `drive`, `documents`, `spreadsheets` | `folderId` (empty: My Drive) |
| Microsoft Graph | `Files.Read` | `Files.ReadWrite` | `account` (`organization` or `personal`), `driveId`, `siteId`, `itemId` |

An `organization` account needs a `siteId` or a `driveId`, and a SharePoint library also needs `Sites.Read.All` or `Sites.ReadWrite.All`.

## How the agent works on files

The agent has one tool for files, `run_command`. A session's first call boots its Firecracker microVM on the sandbox host, which stays up for the session's later calls until the session's harness closes; a call whose VM ends fails, and the next call boots a new one. Each call runs its script with bash in `/workspace`, as an unprivileged user, with native tools (coreutils, git, Python, jq) and no network. The guest mounts `/workspace` over 9P2000.L on a vsock connection, and the supervisor serves it from the tree (`vfs.Files`), so a script reads and writes the sources directly.

- Text, Markdown, JSON, YAML and code read and write as bytes.
- Google Docs, Sheets, Word (`.docx`) and Excel (`.xlsx`) read as their text and cannot be written. Word and Excel need `WithCodecs(adapters.Codecs()...)` on the tree.
- Other types, such as images, read and write as bytes.
- A write goes to the source when the script closes the file. Nothing is cached between calls, and only the workspace is sure to last from one call to the next.

`run_command` asks no permission on its own. To have the user allow each script, attach the middleware: `sandbox.RunCommand(client).With(tacklr.AskPermission)` (see [Tools](tools.md#middleware)). Without a sandbox client, the agent has no file access. To add the tool yourself, add `sandbox.RunCommand(client)` to `AgentOptions.Tools`.

## Use the workspace from Go

A `*vfs.MountSession` is the tree for one session. `Route` picks the source of a path, and the file operations are on the route:

```go
ms, err := vfs.Tree(vfs.At("work", vfs.Local("/srv/tacklr/work")))(ctx, "session-1", vfs.Request{})

note := ms.Route(ctx, "/workspace/work/note.txt")
err = note.WriteFile(ctx, []byte("a\nb\nc\n"))

doc, err := note.ReadText(ctx) // the file as a document, through its codec
fmt.Println(doc.Text())
```

| `Route` method | Does |
|---|---|
| `ReadFile`, `WriteFile` | Whole files as bytes. |
| `Open` | Streams a file, with range reads on remote sources. |
| `ReadText`, `OpenDocument` | A file as a document, through its codec. A document cannot be written back. |
| `Stat`, `ReadDir`, `MkdirAll`, `Remove` | The usual file operations. |

`FileInfo.Version` changes when a file's content changes (an ETag on S3 and Azure Blob, a checksum on Drive, a content tag on Graph), so you can find changed files without reading them.

### Limits

| Limit | Value |
|---|---|
| A whole-file read or write | 32 MiB (`vfs.MaxReadFileBytes`) |
`Open` streams, so it has no file size limit.

### Errors

| Error | Means |
|---|---|
| `vfs.ErrNotExist` | The file does not exist. |
| `vfs.ErrNotMounted` | The path is not under a mount. |
| `vfs.ErrReadOnly` | The mount is read-only. |
| `vfs.ErrTooLarge` | The file is over the size limit. |
| `vfs.ErrNoCodec`, `vfs.ErrNotTextual` | The file's type cannot be read as a document. |
| `vfs.ErrAuthExpired` | The user's token expired and could not be refreshed. The session waits for the client to send a new one. |
| `vfs.ErrPermission` | The source refused the request. |

Only a user's token is `ErrAuthExpired`. A service credential that S3 or Azure Blob refuses (a 401) is an ordinary error of the call.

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

A `File` is an `io.ReadCloser` and an `io.ReaderAt` with a `Stat() FileInfo`. `Stat` must set `FileInfo.MediaType` on files, and should set `Version`. Your `Open` checks that the root is a directory it can reach. Keep your clients and credentials in the `Open` closure, not in the mount, so they never reach the session's log.
