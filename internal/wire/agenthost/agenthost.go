// Package agenthost is the frames of the agent host link, between an agent host built
// with a tacklr SDK and its engine, written by hand on both sides. Every
// frame is one Control frame of internal/wire/frame whose body is an
// Envelope. The agent host opens every stream: one control stream at
// PathRegister, then one stream per unit of work the engine asks for with
// a work notification, which starts with attach.
package agenthost

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/ryanaldo34/tacklr/internal/wire/frame"
)

// Protocol is the version of the link this package speaks.
const Protocol = 1

// MaxMessage is the largest message on the link, and the most bytes of
// unfinished messages one stream carries at once: 32 MiB, the largest
// file a VFS reads whole and the largest body of the engine's host API,
// behind one frame of JSON.
const MaxMessage = 32<<20 + frame.Size

var format = frame.Format{MaxMessage: MaxMessage, MaxKind: frame.Control}

// PathRegister is where the agent host opens its control stream.
const PathRegister = "/v1/register"

// Endpoint is a stream the engine asks the agent host to open, with a work
// notification.
type Endpoint string

const (
	EndpointCall       Endpoint = "call"
	EndpointMiddleware Endpoint = "middleware"
	EndpointHost       Endpoint = "host"
)

// Path is the URL path of the endpoint's streams.
func (e Endpoint) Path() string { return "/v1/" + string(e) }

// The frame types. Register goes from the agent host on the control stream,
// and the engine answers result (Registered) or error (Error, kind
// invalid). Work and replaced are the engine's notifications on the
// control stream after that. Attach is the first frame of every other
// stream. Violation is sent by the side that sees a protocol violation,
// before it resets the stream.
const (
	TypeRegister  = "register"
	TypeResult    = "result"
	TypeError     = "error"
	TypeWork      = "work"
	TypeReplaced  = "replaced"
	TypeAttach    = "attach"
	TypeViolation = "violation"
)

// Envelope is the body of every frame. ID is set on a request, unique per
// sender per stream and counted from 1; Re on a response is the ID it
// answers; a notification has neither. Job is the key of the job the frame
// belongs to, empty for the call itself. Trace is the W3C trace context of
// the sender's current span.
type Envelope struct {
	Type  string            `json:"type"`
	ID    uint64            `json:"id,omitempty"`
	Re    uint64            `json:"re,omitempty"`
	Job   string            `json:"job,omitempty"`
	Trace map[string]string `json:"trace"`
	Body  json.RawMessage   `json:"-"`
}

// New is an envelope of typ with trace and body as its JSON, or as
// itself when body is Raw. Any other body must encode as JSON.
func New(typ string, trace map[string]string, body any) Envelope {
	if raw, ok := body.(Raw); ok {
		return Envelope{Type: typ, Trace: trace, Body: json.RawMessage(raw)}
	}
	raw, _ := json.Marshal(body)
	return Envelope{Type: typ, Trace: trace, Body: raw}
}

// Raw is a body that an envelope carries as its own bytes, not as JSON.
type Raw []byte

// Decode decodes e's body into v, refusing a field v does not have, or
// takes it as it is into a *Raw.
func (e Envelope) Decode(v any) error {
	if raw, ok := v.(*Raw); ok {
		*raw = Raw(e.Body)
		return nil
	}
	return frame.Decode(e.Body, v)
}

// NewWriter is a writer of envelopes to one stream, w.
func NewWriter(w io.Writer) *frame.Writer {
	return format.NewWriter(w)
}

// NewReader is a reader of envelopes from one stream, r.
func NewReader(r io.Reader) *frame.Reader {
	return format.NewReader(r)
}

// Write writes e as one message. It fails with frame.ErrTooLarge, without
// writing, for an envelope larger than MaxMessage, and with the stream's
// error.
func Write(w *frame.Writer, e Envelope) error {
	head, _ := json.Marshal(e)
	return w.Write(frame.Control, head, newline, e.Body)
}

var newline = []byte{'\n'}

// Read reads one envelope, whose Body is the message's own bytes. It
// returns io.EOF when the stream ends before a message starts, and
// frame.ErrViolation for frames or a message that is not one envelope.
func Read(r *frame.Reader) (Envelope, error) {
	_, message, err := r.Read()
	if err != nil {
		return Envelope{}, err
	}
	head, body, _ := bytes.Cut(message, newline)
	var e Envelope
	if err := frame.Decode(head, &e); err != nil {
		return Envelope{}, fmt.Errorf("%w: the message has no envelope: %w", frame.ErrViolation, err)
	}
	e.Body = body
	return e, nil
}

// Reply sends with send the answer to request req, in trace: a result
// of body, or err's error when err is not nil. A result larger than
// MaxMessage is answered with that error. It fails with send's error.
func Reply(send func(Envelope) error, trace map[string]string, req Envelope, body any, err error) error {
	reply := New(TypeResult, trace, body)
	if err != nil {
		reply = New(TypeError, trace, ErrorOf(err))
	}
	reply.Re, reply.Job = req.ID, req.Job
	err = send(reply)
	if errors.Is(err, frame.ErrTooLarge) {
		return Reply(send, trace, req, nil, err)
	}
	return err
}

// Register is the body of register: the protocol version, the manifest as
// the exact bytes its digest is computed over, and the secrets.
type Register struct {
	Protocol int             `json:"protocol"`
	Manifest json.RawMessage `json:"manifest"`
	Secrets  Secrets         `json:"secrets"`
}

// Registered is the body of the engine's result to register.
type Registered struct {
	Digest string `json:"digest"`
}

// Work is the body of a work notification: open a stream on Endpoint and
// attach to it with Ticket.
type Work struct {
	Endpoint Endpoint `json:"endpoint"`
	Ticket   string   `json:"ticket"`
}

// Attach is the body of the first frame of a stream the engine asked for.
type Attach struct {
	Ticket string `json:"ticket"`
}

// Violation is the body of violation.
type Violation struct {
	Text string `json:"text"`
}

// KindInvalid is the error kind of a bad request, a refused register
// included.
const KindInvalid = "invalid"

// Error is the body of an error response. A refused register has one
// failure per line in Text.
type Error struct {
	Kind    string   `json:"kind"`
	Text    string   `json:"text"`
	Fatal   bool     `json:"fatal,omitempty"`
	Expired []string `json:"expired,omitempty"`
}

// Digest is the digest of a registration: the hex SHA-256 of the manifest's
// bytes as register carries them. Secrets are not part of it.
func Digest(manifest []byte) string {
	sum := sha256.Sum256(manifest)
	return hex.EncodeToString(sum[:])
}
