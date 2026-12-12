package session

import (
	"time"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/message"
)

// EventType categorizes events sent to the caller.
type EventType string

// The types of an event.
const (
	EventMessage      EventType = "message"
	EventReasoning    EventType = "reasoning"
	EventFunctionCall EventType = "function_call"
	EventToolResult   EventType = "tool_result"
	EventComplete     EventType = "complete"
	EventError        EventType = "error"
	EventAsk          EventType = "ask"
	EventExpired      EventType = "expired"
	EventToolUpdate   EventType = "tool_update"
	EventPlanUpdate   EventType = "plan_update"
	// EventRetrying is a side effect of a call (MessageID) whose attempt
	// failed and runs again after a backoff (Retrying).
	EventRetrying EventType = "retrying"
	// The session's lifecycle, as the engine applies it: a cancel it took,
	// the user's interrupt that parked its turn, a renewal of the
	// credentials it or a job waited for, the end of a job or a specialist
	// it took (Job, and its output as Content), its close, and its end,
	// after which it takes no wake but a close.
	EventCancelled   EventType = "cancelled"
	EventInterrupted EventType = "interrupted"
	EventRenewed     EventType = "renewed"
	EventDelivered   EventType = "delivered"
	EventClosed      EventType = "closed"
	EventEnded       EventType = "ended"
)

// Event is one thing a session did, for its subscribers.
type Event struct {
	// Seq is the entry of a logged event in its session's log, set as it
	// is read from the log: a subscriber that reconnects after it misses
	// none. A live event has none.
	Seq       Seq                `json:"seq,omitempty"`
	Type      EventType          `json:"type"`
	MessageID string             `json:"messageId,omitempty"`
	Content   string             `json:"content,omitempty"`
	Data      []byte             `json:"data,omitempty"`
	ToolCalls []message.ToolCall `json:"toolCalls,omitempty"`
	// Delta marks a piece of a message or reasoning text as the model
	// streams it. A delta goes live to the subscribers that listen now and
	// is never stored: the message's complete event, which is stored,
	// carries its full text.
	Delta bool `json:"delta,omitempty"`
	// Failure is why the turn failed, on its error event.
	Failure *Failure `json:"failure,omitempty"`
	// Ask is what a parked call asks its user, on its ask event.
	Ask *Ask `json:"ask,omitempty"`
	// Expired is the user credentials the session waits for, on its
	// expired event.
	Expired *credential.Expired `json:"expired,omitempty"`
	// Job is the id of the job or specialist whose end a delivered event
	// is.
	Job string `json:"job,omitempty"`
	// Retrying is the side effect that runs again, on its retrying event.
	Retrying *Retrying `json:"retrying,omitempty"`
}

// Retrying is a side effect whose attempt failed and that runs again: its
// key in its call, how many of its attempts failed, the backoff before the
// next one, and the kind of the error the last one failed with.
type Retrying struct {
	Key     string        `json:"key"`
	Attempt int           `json:"attempt"`
	Wait    time.Duration `json:"wait"`
	Kind    string        `json:"kind"`
}

// Live reports whether ev goes only to the subscribers that listen now and
// is never stored: a delta, a tool's progress update, or a side effect that
// runs again.
func (ev Event) Live() bool {
	return ev.Delta || ev.Type == EventToolUpdate || ev.Type == EventRetrying
}

// Failure is why a turn failed, as plain data that a log and a wire keep:
// its text, and its kind when a client acts on it.
type Failure struct {
	Text string   `json:"text"`
	Kind FailKind `json:"kind,omitempty"`
}

// FailKind names a turn failure a client acts on: a cancel, an agent or
// specialist the session runs that its agent host no longer has, or the
// class of the model's stop (model.StopClass): a refusal, the token limit,
// a request over the context window. Empty is any other failure.
type FailKind string

// The kinds of a failure.
const (
	FailRefused       FailKind = "refused"
	FailMaxTokens     FailKind = "max_tokens"
	FailContextLength FailKind = "context_length"
	FailCancelled     FailKind = "cancelled"
	FailNotFound      FailKind = "not_found"
)
