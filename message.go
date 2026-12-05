package tacklr

import (
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

type TodoStatus string

const (
	TodoStatusPending    TodoStatus = "pending"
	TodoStatusCompleted  TodoStatus = "completed"
	TodoStatusInProgress TodoStatus = "in_progress"
)

// LLMResponseChunk is the streaming unit emitted by a Model's
// Invoke call. Provider parse only — not client-facing wire.
type LLMResponseChunk struct {
	MessageId  string
	ToolCalls  []message.ToolCall
	Type       session.EventType
	Content    string
	IsComplete bool
	// Error is the stream's failure, on its last chunk (Type ==
	// session.EventError): errors.Is finds the stop-reason sentinels
	// (refusal, max_tokens, …) in it.
	Error error

	// Usage is the request's token usage when the provider reports it
	// (on its last chunk); zero is not reported.
	Usage telemetry.TokenUsage

	// EncryptedContent is the provider's opaque data for a reasoning item,
	// which only the provider client reads. It is copied onto the Message so
	// a later request can replay the item without provider-side storage.
	EncryptedContent string
}

// Todo is one item in an agent plan list (create_plan / plan_update stream data).
type Todo struct {
	Title       string     `json:"title" desc:"Todo title. Must be unique in the list."`
	Status      TodoStatus `json:"status" desc:"pending, in_progress, or completed."`
	Description string     `json:"description" desc:"Objective, expected outcomes, and acceptance criteria."`
}
