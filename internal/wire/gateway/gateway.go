// Package gateway is the messages of the file gateway's two links: the
// grant link, from the session runtime to the gateway (one HTTP/2 stream
// per worker, Message), and the files API, from a supervisor to the
// gateway (one HTTP/2 request per file call, naming its grant in
// GrantHeader).
//
// The grant link's messages are internal/wire/frame's control messages: a
// JSON body with a "type" field. The files API's bodies are JSON, but for
// a read's and a write's, which are the file's bytes.
package gateway

import (
	"encoding/json"
	"io"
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
// of unfinished messages its stream carries at once: 1 MiB.
const MaxMessage = 1 << 20

var format = frame.Format{MaxMessage: MaxMessage, MaxKind: frame.Control}

// The message types of the grant link. Open, bind and credentials come
// from the session runtime; bound, credentials.get and credentials.refresh
// from the gateway. A bind goes when none is pending.
const (
	TypeOpen               = "open"
	TypeBind               = "bind"
	TypeBound              = "bound"
	TypeCredentialsGet     = "credentials.get"
	TypeCredentialsRefresh = "credentials.refresh"
	TypeCredentials        = "credentials"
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
// the credential when the user has none.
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
	body, _ := json.Marshal(m)
	return w.Write(frame.Control, body)
}

// Read reads one message: a field that Message does not have is an error.
// It returns io.EOF when the stream ends before a message starts, and
// frame.ErrViolation for frames it cannot trust.
func Read(r *frame.Reader) (Message, error) {
	_, body, err := r.Read()
	if err != nil {
		return Message{}, err
	}
	var m Message
	err = frame.Decode(body, &m)
	return m, err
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
