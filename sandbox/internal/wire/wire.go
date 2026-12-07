// Package wire is the messages of the sandbox's two
// links: the client link, from the session runtime to the supervisor (one
// HTTP/2 stream per worker, ClientMessage), and the guest link, from the
// supervisor to the worker in its VM (a vsock connection, GuestMessage).
// The worker's files do not travel in frames: the guest mounts /workspace
// over 9P2000.L on a vsock connection of its own.
//
// Frames are internal/wire/frame's: control (a JSON body with a "type"
// field), or the stdout or stderr bytes of a run.
package wire

import (
	"io"

	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// StreamPath is the URL path where a client opens a worker stream.
const StreamPath = "/v1/worker"

// The vsock ports that the guest connects to on the host: the control
// frames, and the 9P2000.L server of /workspace.
const (
	ControlPort   = 1024
	WorkspacePort = 564
)

// GuestUID and GuestGID are the agent user and group that scripts run as
// in the guest, and that own every file of /workspace.
const (
	GuestUID = 1000
	GuestGID = 1000
)

// MaxBody is the largest frame body.
const MaxBody = 1 << 20

// The frame kinds.
const (
	KindControl      = frame.Control
	KindStdout  byte = 2
	KindStderr  byte = 3
)

// format is the frames of both links: control, stdout and stderr.
var format = frame.Format{MaxBody: MaxBody, MaxKind: KindStderr}

// The message types. On the client link, open and run come from the
// client, and ready, done and exit from the supervisor. On the
// guest link, run and stop come from the supervisor, and ready and done
// from the guest. One run goes at a time.
const (
	TypeOpen  = "open"
	TypeReady = "ready"
	TypeRun   = "run"
	TypeStop  = "stop"
	TypeDone  = "done"
	TypeExit  = "exit"
)

// ClientMessage is a control message of the client link. Open names the
// session and the root of its tree, and carries the trace context (Trace,
// W3C) of the start. A run carries its script, the bindings of its call,
// which hold no secret, and its trace context. Done has the script's exit code, or the reason (Error) it
// did not run, and the folders whose credentials lapsed during the run
// (Expired). Exit is how the VM ended.
type ClientMessage struct {
	Type     string            `json:"type"`
	Session  string            `json:"session,omitempty"`
	Root     string            `json:"root,omitempty"`
	Script   string            `json:"script,omitempty"`
	Bindings []mount.Binding   `json:"bindings,omitempty"`
	Trace    map[string]string `json:"trace,omitempty"`
	Code     int               `json:"code,omitempty"`
	Error    string            `json:"error,omitempty"`
	Expired  []string          `json:"expired,omitempty"`
	Exit     *Exit             `json:"exit,omitempty"`
}

// GuestMessage is a control message of the guest link: a run's script, and
// done's exit code, or the reason (Error) the script did not run.
type GuestMessage struct {
	Type   string `json:"type"`
	Script string `json:"script,omitempty"`
	Code   int    `json:"code,omitempty"`
	Error  string `json:"error,omitempty"`
}

// Message is a control message of either link.
type Message interface {
	ClientMessage | GuestMessage
}

// Frame is one frame: a control message, or output bytes of a run.
type Frame[M Message] struct {
	// Kind is KindControl, KindStdout or KindStderr.
	Kind byte
	// Message is the control message when Kind is KindControl.
	Message M
	// Data is the output bytes otherwise.
	Data []byte
}

// Exit is how a worker's VM ended: the exit of its Firecracker process.
type Exit struct {
	// Code is the exit code, or -1 when a signal ended the process.
	Code int `json:"code"`
	// Signal is the name of the signal that ended the process (SIGKILL,
	// SIGSYS), or empty.
	Signal string `json:"signal,omitempty"`
}

// Write writes m as one control frame, in one write.
func Write[M Message](w io.Writer, m M) error {
	return format.WriteJSON(w, m)
}

// WriteFrame writes f as its kind, in one write.
func WriteFrame[M Message](w io.Writer, f Frame[M]) error {
	if f.Kind == KindControl {
		return Write(w, f.Message)
	}
	return format.Write(w, f.Kind, f.Data)
}

// Read reads one frame, and decodes it if it is a control frame: a field
// that M does not have is an error. It returns io.EOF when the stream ends
// before a frame starts.
func Read[M Message](r io.Reader) (Frame[M], error) {
	kind, body, err := format.Read(r)
	if err != nil || kind != KindControl {
		return Frame[M]{Kind: kind, Data: body}, err
	}
	var m M
	if err := frame.Decode(body, &m); err != nil {
		return Frame[M]{}, err
	}
	return Frame[M]{Kind: kind, Message: m}, nil
}
