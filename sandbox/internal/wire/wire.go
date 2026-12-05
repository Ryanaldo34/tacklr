// Package wire is the frame format and the messages of the sandbox. The same
// frames go on both links: from the session runtime to the supervisor (one
// HTTP/2 stream per worker) and from the supervisor to the worker in its VM
// (a vsock connection). The worker's files do not travel in frames: the
// guest mounts /workspace over 9P2000.L on a vsock connection of its own.
//
// A frame is a 5-byte header and a body. The header is the body length as a
// big-endian uint32, then one kind byte: control (a JSON body with a "type"
// field), or the stdout or stderr bytes of a run.
package wire

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"sync"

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

// The message types. Ready, pong and done come from the worker; open, ping,
// stop and run from the client. Exit and refused come from the supervisor:
// refused, before ready, has the status (Code) and the reason (Error) the
// worker did not start for. Token is the supervisor's request for a new
// credential of a binding, and the client's reply with the same ID.
const (
	TypeOpen    = "open"
	TypeReady   = "ready"
	TypePing    = "ping"
	TypePong    = "pong"
	TypeStop    = "stop"
	TypeRun     = "run"
	TypeDone    = "done"
	TypeExit    = "exit"
	TypeToken   = "token"
	TypeRefused = "refused"
)

// Message is one control message. Only the fields of its Type are set.
type Message struct {
	Type        string            `json:"type"`
	ID          uint64            `json:"id,omitzero"`
	Script      string            `json:"script,omitempty"`
	Session     string            `json:"session,omitempty"`
	Bindings    []mount.Binding   `json:"bindings,omitempty"`
	Code        *int              `json:"code,omitempty"`
	Error       string            `json:"error,omitempty"`
	Enforcement *Enforcement      `json:"enforcement,omitempty"`
	Exit        *Exit             `json:"exit,omitempty"`
	Binding     *mount.Binding    `json:"binding,omitempty"`
	Credential  *mount.Credential `json:"credential,omitempty"`
}

// Frame is one frame: a control message, or output bytes of a run.
type Frame struct {
	// Kind is KindControl, KindStdout or KindStderr.
	Kind byte
	// Message is the control message when Kind is KindControl.
	Message Message
	// Data is the output bytes otherwise.
	Data []byte
}

// Enforcement is how the supervisor isolates a worker.
type Enforcement struct {
	// Hypervisor is the hypervisor of the worker's VM: firecracker.
	Hypervisor string `json:"hypervisor"`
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
func Write(w io.Writer, m Message) error {
	body, _ := json.Marshal(m)
	return write(w, KindControl, body)
}

// WriteData writes data as one frame of kind, in one write.
func WriteData(w io.Writer, kind byte, data []byte) error {
	return write(w, kind, data)
}

// write refuses a body larger than MaxBody, as Read does.
func write(w io.Writer, kind byte, body []byte) error {
	length := len(body)
	if length < 0 || length > MaxBody {
		return fmt.Errorf("wire: frame body of %d bytes is larger than %d", length, MaxBody)
	}
	var header [headerSize]byte
	binary.BigEndian.PutUint32(header[:4], uint32(length))
	header[4] = kind
	_, err := w.Write(append(header[:], body...))
	return err
}

// Read reads one frame, and decodes it if it is a control frame. It returns
// io.EOF when the stream ends before a frame starts.
func Read(r io.Reader) (Frame, error) {
	var header [headerSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return Frame{}, err
	}
	length, kind := binary.BigEndian.Uint32(header[:4]), header[4]
	if length > MaxBody {
		return Frame{}, fmt.Errorf("wire: frame body of %d bytes is larger than %d", length, MaxBody)
	}
	if kind < KindControl || kind > KindStderr {
		return Frame{}, fmt.Errorf("wire: frame kind %d is not known", kind)
	}
	body := make([]byte, length)
	if _, err := io.ReadFull(r, body); err != nil {
		return Frame{}, fmt.Errorf("wire: frame body ends early: %w", err)
	}
	if kind != KindControl {
		return Frame{Kind: kind, Data: body}, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	var m Message
	if err := decoder.Decode(&m); err != nil {
		return Frame{}, fmt.Errorf("wire: frame body: %w", err)
	}
	return Frame{Kind: kind, Message: m}, nil
}

// Calls pairs the requests one side of a link sends with the replies of
// the same ID. Its zero value is ready, and its first ID is 0.
type Calls struct {
	mu      sync.Mutex
	next    uint64
	waiting map[uint64]chan Message
	ended   error
}

// Call takes the next ID, hands it to send, which writes the request, and
// waits for the reply with that ID. send runs under the lock, so requests
// go out in ID order. Call returns the error of End if the calls end
// first, or have ended, and ctx.Err() if ctx ends first.
func (c *Calls) Call(ctx context.Context, send func(id uint64)) (Message, error) {
	reply := make(chan Message, 1)
	c.mu.Lock()
	if c.ended != nil {
		defer c.mu.Unlock()
		return Message{}, c.ended
	}
	if c.waiting == nil {
		c.waiting = map[uint64]chan Message{}
	}
	id := c.next
	c.next++
	c.waiting[id] = reply
	send(id)
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.waiting, id)
		c.mu.Unlock()
	}()
	select {
	case m, ok := <-reply:
		if !ok {
			return Message{}, c.ended
		}
		return m, nil
	case <-ctx.Done():
		return Message{}, ctx.Err()
	}
}

// Reply hands m to the call that waits for m.ID, if one does.
func (c *Calls) Reply(m Message) {
	c.mu.Lock()
	reply := c.waiting[m.ID]
	delete(c.waiting, m.ID)
	c.mu.Unlock()
	if reply != nil {
		reply <- m
	}
}

// End ends each call that waits, and each later one, with err.
func (c *Calls) End(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ended = err
	for _, reply := range c.waiting {
		close(reply)
	}
	c.waiting = nil
}
