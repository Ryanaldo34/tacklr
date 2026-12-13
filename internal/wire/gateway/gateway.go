// Package gateway is the messages of the file gateway's two links: the
// grant link, from the session runtime to the gateway (one HTTP/2 stream
// per worker, Message), and the files API, from a supervisor to the
// gateway (one HTTP/2 request per file call, naming its grant in
// GrantHeader).
//
// The grant link's messages are internal/wire/frame's control messages: a
// JSON body with a "type" field, then a newline and the raw bytes of a
// file call's data (Pack). The files API's bodies are JSON, but for a
// read's and a write's, which are the file's bytes.
package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"slices"
	"time"

	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// GrantPath is the URL path where the session runtime opens a grant
// stream.
const GrantPath = "/v1/grant"

// The URL paths of the files API. Mounts lists the grant's mounts. The
// others name a mount of the grant's tree and a path in it as query
// parameters (QueryMount, QueryPath). Stat and List answer JSON. Read
// takes one byte range in the Range header and answers 206 with the
// range. Write takes the whole file as the body.
const (
	MountsPath = "/v1/mounts"
	StatPath   = "/v1/fs/stat"
	ListPath   = "/v1/fs/list"
	MkdirPath  = "/v1/fs/mkdir"
	RemovePath = "/v1/fs/remove"
	ReadPath   = "/v1/fs/read"
	WritePath  = "/v1/fs/write"
)

// GrantHeader is the header in which the gateway answers a grant stream
// with the grant's token, and a files API request names its grant.
const GrantHeader = "Tacklr-Grant"

// QueryMount and QueryPath are the query parameters of a files API call:
// a mount of the grant's tree, and the path, relative to its root ("" is
// the root), of a file in it.
const (
	QueryMount = "mount"
	QueryPath  = "path"
)

// MaxMessage is the largest message of the grant link, and the most bytes
// of unfinished messages its stream carries at once: a file a VFS writes
// whole, 32 MiB, behind one frame of JSON.
const MaxMessage = 32<<20 + frame.Size

var format = frame.Format{MaxMessage: MaxMessage, MaxKind: frame.Control}

// The message types of the grant link. Open, bind, credentials and
// file.result come from the session runtime; bound, credentials.get,
// credentials.refresh and file from the gateway. A bind goes when none is
// pending.
const (
	TypeOpen               = "open"
	TypeBind               = "bind"
	TypeBound              = "bound"
	TypeCredentialsGet     = "credentials.get"
	TypeCredentialsRefresh = "credentials.refresh"
	TypeCredentials        = "credentials"
	TypeFile               = "file"
	TypeFileResult         = "file.result"
)

// Message is a message of the grant link. Open names the session, the
// root of its tree and the supervisor whose certificate the grant's file
// calls must carry (Supervisor, its server name), and carries the trace
// context (Trace, W3C) of the start; the gateway answers it with the
// grant's token in the GrantHeader of its response. Bind carries the bindings of the next run, which hold no
// secret, and its trace context; bound answers it with the Error of a
// tree that did not open, or Expired naming the folders whose credentials
// lapsed. A credentials request has its ID, the credential's Name, and
// for a refresh the stale Credential; the session runtime answers it for
// the root of the session's tree, with Re the request's ID and the
// Credential, or the Error of a request that failed, or Expired naming
// the credential when the user has none. A file request has its ID and
// the call of a folder the agent host serves (File), with a write's bytes
// (Data); file.result answers it with Re, the Result and a read's bytes.
type Message struct {
	Type       string            `json:"type"`
	Session    string            `json:"session,omitempty"`
	Root       string            `json:"root,omitempty"`
	Supervisor string            `json:"supervisor,omitempty"`
	Bindings   []mount.Binding   `json:"bindings,omitempty"`
	Trace      map[string]string `json:"trace,omitempty"`
	Error      string            `json:"error,omitempty"`
	Expired    []string          `json:"expired,omitempty"`
	ID         uint64            `json:"id,omitempty"`
	Re         uint64            `json:"re,omitempty"`
	Name       string            `json:"name,omitempty"`
	Credential Credential        `json:"credential,omitzero"`
	File       FileCall          `json:"file,omitzero"`
	Result     FileResult        `json:"result,omitzero"`
	Data       []byte            `json:"-"`
}

// Credential is one access token of a user, as every link carries it: a
// folder's travels on the grant link only and never reaches a sandbox
// host.
type Credential struct {
	Name      string    `json:"name"`
	Provider  string    `json:"provider,omitempty"`
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at,omitzero"`
}

// NewWriter is a writer of messages to one stream, w.
func NewWriter(w io.Writer) *frame.Writer {
	return format.NewWriter(w)
}

// NewReader is a reader of messages from one stream, r.
func NewReader(r io.Reader) *frame.Reader {
	return format.NewReader(r)
}

// Write writes m as one message. It fails with frame.ErrTooLarge, without
// writing, for a message larger than MaxMessage, and with the stream's
// error.
func Write(w *frame.Writer, m Message) error {
	head, _ := json.Marshal(m)
	return w.Write(frame.Control, head, newline, m.Data)
}

// Read reads one message: a field that Message does not have is an error.
// It returns io.EOF when the stream ends before a message starts, and
// frame.ErrViolation for frames it cannot trust.
func Read(r *frame.Reader) (Message, error) {
	_, body, err := r.Read()
	if err != nil {
		return Message{}, err
	}
	m, data, err := Unpack[Message](body)
	if len(data) > 0 {
		m.Data = data
	}
	return m, err
}

var newline = []byte{'\n'}

// Pack is v's JSON, a newline, and data: the body of a message that
// carries a file's bytes, which Unpack takes apart.
func Pack(v any, data []byte) []byte {
	head, _ := json.Marshal(v)
	return slices.Concat(head, newline, data)
}

// Unpack takes apart the body Pack made: the T its JSON decodes as, which
// refuses a field T does not have, and the data after it.
func Unpack[T any](body []byte) (T, []byte, error) {
	head, data, _ := bytes.Cut(body, newline)
	var v T
	err := frame.Decode(head, &v)
	return v, data, err
}

// The operations of a FileCall.
const (
	OpStat   = "stat"
	OpList   = "list"
	OpRead   = "read"
	OpWrite  = "write"
	OpMkdir  = "mkdir"
	OpRemove = "remove"
)

// FileCall is one operation (Op) on the file at Path, relative to the
// root of the mount named Mount: a read of N bytes from Off, or a write of
// the call's data as the whole file. A call of a folder the agent host
// serves also carries the folder's Binding, and the session and root of
// the tree, so the agent host answers it with nothing kept.
type FileCall struct {
	Op      string         `json:"op"`
	Mount   string         `json:"mount"`
	Path    string         `json:"path"`
	Off     int64          `json:"off,omitempty"`
	N       int64          `json:"n,omitempty"`
	Binding *mount.Binding `json:"binding,omitempty"`
	Session string         `json:"session,omitempty"`
	Root    string         `json:"root,omitempty"`
}

// FileResult answers a FileCall: a stat's Info, a list's Entries, a
// read's Size, the size of the file as it opened (its bytes are the
// data), or the Error of a call that failed.
type FileResult struct {
	Info    FileInfo   `json:"info,omitzero"`
	Entries []DirEntry `json:"entries,omitempty"`
	Size    int64      `json:"size,omitempty"`
	Error   *Error     `json:"error,omitempty"`
}

// Mount is one mount of a grant's tree: its name under /workspace, and
// whether the files API takes changes to it.
type Mount struct {
	Name     string `json:"name"`
	Writable bool   `json:"writable,omitempty"`
}

// FileInfo is the answer of a stat: the file or directory at the path.
type FileInfo struct {
	Name      string    `json:"name"`
	Size      int64     `json:"size,omitempty"`
	ModTime   time.Time `json:"mod_time,omitzero"`
	IsDir     bool      `json:"is_dir,omitempty"`
	MediaType string    `json:"media_type,omitempty"`
	Version   string    `json:"version,omitempty"`
}

// DirEntry is one entry of a list's answer.
type DirEntry struct {
	Name  string `json:"name"`
	IsDir bool   `json:"is_dir,omitempty"`
}

// Error is the body of a files API request that failed. Code is the text
// of the vfs sentinel error it is (vfs.ErrNotExist's "not found"), or
// CodeExpired with Expired naming the folders whose credentials lapsed,
// or empty for any other error, which Message describes.
type Error struct {
	Code    string   `json:"code,omitempty"`
	Message string   `json:"message"`
	Expired []string `json:"expired,omitempty"`
}

// CodeExpired is the code of a request whose folder's credentials lapsed.
const CodeExpired = "expired"
