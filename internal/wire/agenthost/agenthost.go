// Package agenthost is the frames of the agent host link, between an agent host built
// with a tacklr SDK and its engine, written by hand on both sides. Every
// frame is one Control frame of internal/wire/frame whose body is an
// Envelope. The agent host opens every stream: one control stream at
// PathRegister, then one stream per unit of work the engine asks for with
// a work notification, which starts with attach.
package agenthost

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/wire/frame"
)

// Protocol is the version of the link this package speaks.
const Protocol = 1

// MaxBody is the largest frame body on the link.
const MaxBody = 8 << 20

var format = frame.Format{MaxBody: MaxBody, MaxKind: frame.Control}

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
	Body  json.RawMessage   `json:"body,omitempty"`
}

// New is an envelope of typ with trace and body as its JSON. body must
// encode as JSON.
func New(typ string, trace map[string]string, body any) Envelope {
	raw, _ := json.Marshal(body)
	return Envelope{Type: typ, Trace: trace, Body: raw}
}

// Decode decodes e's body into v, refusing a field v does not have.
func (e Envelope) Decode(v any) error {
	return frame.Decode(e.Body, v)
}

// Write writes e as one frame. It refuses an envelope larger than MaxBody
// without writing.
func Write(w io.Writer, e Envelope) error {
	return format.WriteJSON(w, e)
}

// Read reads one envelope. It returns io.EOF when r ends before a frame
// starts, and refuses a frame that is not one envelope.
func Read(r io.Reader) (Envelope, error) {
	_, body, err := format.Read(r)
	if err != nil {
		return Envelope{}, err
	}
	var e Envelope
	err = frame.Decode(body, &e)
	return e, err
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

// Join is the system prompt of sections: each section's text, in order,
// followed by a newline.
func Join(sections []Section) string {
	var b strings.Builder
	for _, s := range sections {
		fmt.Fprintln(&b, s.Text)
	}
	return b.String()
}
