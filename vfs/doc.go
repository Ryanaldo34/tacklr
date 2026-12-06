// Package vfs is Tacklr's virtual filesystem: one /workspace tree per
// session, path I/O, and the documents its codecs read.
//
// # Public surface (hosts)
//
//   - Tree / At / OpenVFS — the host builds one /workspace tree per session;
//     each member is one source at /workspace/<name>.
//   - Request / Slot — the session's bindings and credentials, and what Tree
//     hands each member's Open: its binding and, when bound, a mount.TokenHolder
//     of the host's mount.Credentials named by the member's name.
//   - MountSession / Route — path I/O and ReadText.
//   - Files / OpenFile — the POSIX view a shell sees (the sandbox's 9P server).
//   - GitRepo + GitToken / GitSSHKey — a clone on the sandbox host's disk,
//     a cache of its remote.
//   - Provider / Open / S3API — custom backends. Hosts construct the built-in
//     backends from this package (Local, S3, Blob, Drive, Graph, Git). Drive
//     and Graph call the Google and Graph REST APIs over net/http; a Google
//     Doc or Sheet reads as the JSON of the Docs or Sheets API, which its
//     codec decodes. The S3 and Azure Blob SDK adapters are in packages
//     vfs/awss3 and vfs/azureblob, so this package does not link those SDKs.
//   - File, FileInfo, DirEntry — I/O types. FileInfo.Version changes when
//     the content changes (ETag, md5Checksum, cTag, or local
//     size+mtime+inode). Remote ReadAt uses range requests with read-ahead.
//   - Document / Textual / Structured / TextDocument — content IR, and
//     Block / StyleMeta / Span, its structured view.
//   - Codec / TextCodec / IdentityCodec — each MountSession reads documents
//     with TextCodec, the mounted backends' own types (Drive's Google Docs
//     and Sheets), and what the host adds with OpenVFS.WithCodecs
//     (vfs/adapters has Word and Excel). A second codec for a type is
//     ErrAlreadyRegistered.
//   - StatusErr (an API's HTTP status as a sentinel), MaxReadFileBytes, and
//     the sentinel errors.
//
// Codecs own IR translation: Route.OpenDocument decodes a file's bytes
// with the codec for its media type, and providers only move bytes. A file
// whose codec is not an IdentityCodec is a document: the shell reads it as
// its projected text and cannot write it. Every other file is bytes.
//
// This package never imports brain. Host paths and bucket details stay
// inside providers; MountSession only keeps the members and routes paths.
// Longer guide: docs/workspace.md in the repo root.
package vfs
