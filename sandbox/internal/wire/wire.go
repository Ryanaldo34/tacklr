// Package wire is the frame format and the messages of the sandbox's two
// links: the client link, from the session runtime to the supervisor (one
// HTTP/2 stream per worker, ClientMessage), and the guest link, from the
// supervisor to the worker in its VM (a vsock connection, GuestMessage).
// The worker's files do not travel in frames: the guest mounts /workspace
// over 9P2000.L on a vsock connection of its own.
//
// A frame is a 5-byte header and a body. The header is the body length as a
// big-endian uint32, then one kind byte: control (a JSON body with a "type"
// field), or the stdout or stderr bytes of a run.
package wire

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"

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

const headerSize = 5

// The frame kinds.
const (
	KindControl byte = 1
	KindStdout  byte = 2
	KindStderr  byte = 3
)

// The message types. On the client link, open and run come from the
// client, and ready, done, exit and refused from the supervisor. On the
// guest link, run and stop come from the supervisor, and ready and done
// from the guest. One run goes at a time.
const (
	TypeOpen    = "open"
	TypeReady   = "ready"
	TypeRun     = "run"
	TypeStop    = "stop"
	TypeDone    = "done"
	TypeExit    = "exit"
	TypeRefused = "refused"
)

// ClientMessage is a control message of the client link. Open names the
// session and the root of its tree, and carries the trace context (Trace,
// W3C) of the start. A run carries its script, the bindings of its call,
// which hold no secret, and its trace context. Done has the script's exit code, or the reason (Error) it
// did not run, and the folders whose credentials lapsed during the run
// (Expired). Exit is how the VM ended. Refused, before ready, has the
// HTTP status (Status) and the reason (Error) the worker did not start
// for.
type ClientMessage struct {
	Type     string            `json:"type"`
	Session  string            `json:"session,omitempty"`
	Root     string            `json:"root,omitempty"`
	Script   string            `json:"script,omitempty"`
	Bindings []mount.Binding   `json:"bindings,omitempty"`
	Trace    map[string]string `json:"trace,omitempty"`
	Code     int               `json:"code,omitempty"`
	Status   int               `json:"status,omitempty"`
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
	body, _ := json.Marshal(m)
	return write(w, KindControl, body)
}

// WriteData writes data as one frame of kind, in one write.
func WriteData(w io.Writer, kind byte, data []byte) error {
	return write(w, kind, data)
}

// WriteFrame writes f as its kind.
func WriteFrame[M Message](w io.Writer, f Frame[M]) error {
	if f.Kind == KindControl {
		return Write(w, f.Message)
	}
	return WriteData(w, f.Kind, f.Data)
}

// write refuses a body larger than MaxBody, as Read does.
func write(w io.Writer, kind byte, body []byte) error {
	length := len(body)
	if length > MaxBody {
		return fmt.Errorf("wire: frame body of %d bytes is larger than %d", length, MaxBody)
	}
	var header [headerSize]byte
	binary.BigEndian.PutUint32(header[:4], uint32(length)) //nolint:gosec // at most MaxBody
	header[4] = kind
	_, err := w.Write(append(header[:], body...))
	return err
}

// Read reads one frame, and decodes it if it is a control frame: a field
// that M does not have is an error. It returns io.EOF when the stream ends
// before a frame starts.
func Read[M Message](r io.Reader) (Frame[M], error) {
	var header [headerSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return Frame[M]{}, err
	}
	length, kind := binary.BigEndian.Uint32(header[:4]), header[4]
	if length > MaxBody {
		return Frame[M]{}, fmt.Errorf("wire: frame body of %d bytes is larger than %d", length, MaxBody)
	}
	if kind < KindControl || kind > KindStderr {
		return Frame[M]{}, fmt.Errorf("wire: frame kind %d is not known", kind)
	}
	body := make([]byte, length)
	if _, err := io.ReadFull(r, body); err != nil {
		return Frame[M]{}, fmt.Errorf("wire: frame body ends early: %w", err)
	}
	if kind != KindControl {
		return Frame[M]{Kind: kind, Data: body}, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	var m M
	if err := decoder.Decode(&m); err != nil {
		return Frame[M]{}, fmt.Errorf("wire: frame body: %w", err)
	}
	return Frame[M]{Kind: kind, Message: m}, nil
}
