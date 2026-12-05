package tacklr

import (
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/telemetry"
)

type TodoStatus string

const (
	TodoStatusPending    TodoStatus = "pending"
	TodoStatusCompleted  TodoStatus = "completed"
	TodoStatusInProgress TodoStatus = "in_progress"
)

// DeltaKind is what a Delta is a piece of: a message's text or its
// reasoning.
type DeltaKind uint8

const (
	DeltaText DeltaKind = iota
	DeltaReasoning
)

// Delta is a piece of a reply's message or reasoning text as the model
// streams it. MessageID names the message it belongs to.
type Delta struct {
	Kind      DeltaKind
	MessageID string
	Content   string
}

// Reply is a model's whole reply: its messages in the order it sent them
// (reasoning, text, and an assistant message for each tool call) and the
// token usage the provider reported, zero when it reported none.
type Reply struct {
	Messages []*message.Message
	Usage    telemetry.TokenUsage
}

// Todo is one item in an agent plan list (create_plan / plan_update stream data).
type Todo struct {
	Title       string     `json:"title" desc:"Todo title. Must be unique in the list."`
	Status      TodoStatus `json:"status" desc:"pending, in_progress, or completed."`
	Description string     `json:"description" desc:"Objective, expected outcomes, and acceptance criteria."`
}
