package session

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/ryanaldo34/tacklr/message"
)

// EventType categorizes events sent to the caller.
type EventType string

const (
	EventMessage      EventType = "message"
	EventReasoning    EventType = "reasoning"
	EventFunctionCall EventType = "function_call"
	EventToolResult   EventType = "tool_result"
	EventComplete     EventType = "complete"
	EventError        EventType = "error"
	EventInterrupt    EventType = "yield"
	EventToolUpdate   EventType = "tool_update"
	EventPlanUpdate   EventType = "plan_update"
)

// Event is the harness interior event bus. Protocols map these events
// to wire formats; the harness does not own protocol framing.
type Event struct {
	Type      EventType
	TurnID    string
	MessageID string
	Content   string
	Data      []byte
	ToolCalls []message.ToolCall
	// Delta marks a piece of a message or reasoning text as the model
	// streams it. A delta goes live to the subscribers that listen now and
	// is never stored: the message's complete event, which is stored,
	// carries its full text. Offset is where the delta's Content starts in
	// that text, in bytes, so a reader sees a gap or a repeat.
	Delta  bool `json:"delta,omitempty"`
	Offset int  `json:"offset,omitempty"`
	// Error is in-process only. Workflow Streams cannot encode error values;
	// Fail is the durable stand-in (the error's text) and FailKind names the
	// sentinel a client acts on: encoding the event writes them from Error,
	// and decoding it rebuilds Error (MarshalJSON, UnmarshalJSON).
	Error    error    `json:"-"`
	Fail     string   `json:"fail,omitempty"`
	FailKind FailKind `json:"failKind,omitempty"`
}

// MarshalJSON encodes an event; a failure's Error goes as its text (Fail)
// and its kind (FailKind), since an error value cannot cross a log, a store
// or a wire. UnmarshalJSON gives it back. The event type owns both
// directions, so no writer or reader converts on its own. (A struct that
// embeds Event gets these methods for itself: name the field instead.)
func (ev Event) MarshalJSON() ([]byte, error) {
	type plain Event
	if ev.Error != nil && ev.Fail == "" {
		ev.Fail, ev.FailKind = ev.Error.Error(), KindOf(ev.Error)
	}
	return json.Marshal(plain(ev))
}

// UnmarshalJSON decodes an event and gives a failure back its Error, which
// errors.Is finds the kind's sentinel in.
func (ev *Event) UnmarshalJSON(raw []byte) error {
	type plain Event
	if err := json.Unmarshal(raw, (*plain)(ev)); err != nil {
		return err
	}
	if ev.Fail != "" {
		ev.Error = ev.FailKind.WithText(ev.Fail)
	}
	return nil
}

// Live reports whether ev goes only to the subscribers that listen now and
// is never stored: a delta, or a tool's progress update.
func (ev Event) Live() bool { return ev.Delta || ev.Type == EventToolUpdate }

// FailKind names a turn failure a client acts on: a refusal, the token
// limit, a request over the context window, or a cancel. Empty is any
// other failure.
type FailKind string

const (
	FailRefused       FailKind = "refused"
	FailMaxTokens     FailKind = "max_tokens"
	FailContextLength FailKind = "context_length"
	FailCancelled     FailKind = "cancelled"
)

// KindOf is the kind of failure err is, or empty.
func KindOf(err error) FailKind {
	if f, ok := errors.AsType[*failure](err); ok {
		return f.kind
	}
	if errors.Is(err, context.Canceled) {
		return FailCancelled
	}
	return ""
}

// FailureEvent is the error event that reports a turn ended with err. It
// carries err for the readers in this process, and its text and kind for
// the ones after a wire, which get it back when they decode the event.
func FailureEvent(err error) Event {
	kind := KindOf(err)
	if kind == FailCancelled {
		err = context.Canceled
	}
	return Event{Type: EventError, Fail: err.Error(), Content: err.Error(), FailKind: kind, Error: err}
}

// WithText is a failure of kind k with its text: errors.Is finds k's
// sentinel after the failure crossed a step boundary or a wire as text.
// With no kind it is an error with text.
func (k FailKind) WithText(text string) error {
	if k == "" {
		return errors.New(text)
	}
	return &failure{kind: k, text: text}
}

// failure is a failure of a kind: the sentinels, and their text after a
// wire. It is the one owner of each kind: errors.Is matches it by kind, a
// request over the context window is also over the token limit, a cancel
// is context.Canceled, and ErrorClass names the kind for telemetry.
type failure struct {
	kind FailKind
	text string
}

func (f *failure) Error() string { return f.text }

// Is matches a failure of the same kind.
func (f *failure) Is(target error) bool {
	t, ok := target.(*failure)
	return ok && t.kind == f.kind
}

// Unwrap is the failure f also is.
func (f *failure) Unwrap() error {
	switch f.kind {
	case FailContextLength:
		return ErrMaxTokens
	case FailCancelled:
		return context.Canceled
	}
	return nil
}

// ErrorClass implements telemetry.ClassedError: the failure's kind.
func (f *failure) ErrorClass() string { return string(f.kind) }
