// Package model is the contract between the harness and a model
// provider: Model, the request it sends and the reply it gives back, and
// the errors a provider reports. Provider clients (anthropic, openai)
// implement it without importing the harness.
package model

import (
	"context"
	"errors"

	"github.com/ryanaldo34/tacklr/message"
)

// Model is a model provider's client. Model and endpoint settings live on
// the concrete client; everything per request is in Request, so one client
// is safe to share across sessions.
type Model interface {
	// Invoke sends req and returns the model's reply once it ended,
	// giving emit each piece of its text as it streams. Its error is any
	// failure, a request the client cannot send included; errors.Is finds
	// the stop errors (ErrModelRefused, ErrMaxTokens, ErrContextLength) in
	// it, and ctx's error once ctx ended.
	Invoke(ctx context.Context, req Request, emit func(Delta)) (Reply, error)
	// CountTokens counts what Invoke would send for req, with the
	// provider. A provider that cannot count fails with ErrCannotCount.
	CountTokens(ctx context.Context, req Request) (int, error)
	// MaxContextWindow is the model's context window in tokens.
	MaxContextWindow() (int, error)
	// SupportsMIME reports whether the model accepts the MIME type as
	// user input. Empty and text/* are always true.
	SupportsMIME(mimeType string) bool
	// Identity names the provider and the model, for the spans of its
	// requests.
	Identity() Identity
}

// Identity is the provider and the model id of a Model: configuration,
// low cardinality.
type Identity struct {
	Provider string
	Model    string
}

// Request is one model request.
type Request struct {
	Messages     []*message.Message
	Tools        []ToolDef
	SystemPrompt string
	// CacheKey is the session id. A provider may send it so it keeps the
	// session's prompt prefix cached.
	CacheKey string
	// ToolChoiceNone asks the provider to keep the tool definitions on the
	// wire but not call them, so a handoff or a summary sends the same
	// cached prefix as a normal turn.
	ToolChoiceNone bool
	// CachePrefix is how many of Messages are the window's protected
	// prefix, which stays the same from request to request: a provider
	// may mark where it ends for its cache.
	CachePrefix int
}

// ToolDef is a tool as a request offers it: the name the model calls it
// by, what it does, the JSON Schema of its arguments, and whether that
// schema lists every property as required so the provider can enforce it.
type ToolDef struct {
	Name        string
	Description string
	Parameters  map[string]any
	Strict      bool
}

// Reply is a model's whole reply: its messages in the order it sent them
// (reasoning, text, and an assistant message for each tool call) and the
// token usage the provider reported, zero when it reported none.
type Reply struct {
	Messages []*message.Message
	Usage    Usage
}

// Usage is the provider-reported token usage of one request.
type Usage struct {
	Input      int
	Output     int
	Reasoning  int
	Cached     int
	CacheWrite int
}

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

// ErrCannotCount is a CountTokens error: the provider has no way to count
// a request's tokens.
var ErrCannotCount = errors.New("the model cannot count tokens")

// ErrNetwork is a transport failure: the dial, the read, a timeout, or an
// upstream 408, 429, or 5xx. Wrap it at the call that hit the network.
var ErrNetwork = errors.New("network")

type networkError struct{ error }

func (e networkError) Unwrap() error { return e.error }

func (e networkError) Is(target error) bool { return target == ErrNetwork }

// Network marks err as a transport failure. The text stays err.Error().
func Network(err error) error {
	if err == nil || errors.Is(err, ErrNetwork) {
		return err
	}
	return networkError{err}
}

// ErrModelRefused, ErrMaxTokens and ErrContextLength are why a reply
// ended without an answer: a refusal, the token limit, and a request the
// provider refused as over the model's context window, which is also
// ErrMaxTokens.
var (
	ErrModelRefused  error = &stop{text: "model refused", class: "refused"}
	ErrMaxTokens     error = &stop{text: "max tokens reached", class: "max_tokens"}
	ErrContextLength error = &stop{text: "max tokens reached: the request is over the context window", class: "context_length", parent: ErrMaxTokens}
)

// stop is a reason a reply ended: its text, the error.type telemetry
// records for it, and the stop it also is.
type stop struct {
	text, class string
	parent      error
}

func (e *stop) Error() string { return e.text }

func (e *stop) Unwrap() error { return e.parent }

// ErrorClass is the error.type of a span that ended with the stop.
func (e *stop) ErrorClass() string { return e.class }

// StopClass is the class of the stop err is: refused, max_tokens or
// context_length (ErrModelRefused, ErrMaxTokens, ErrContextLength), else
// empty. It is the error.type a span records and the kind of failure a
// turn ends with.
func StopClass(err error) string {
	if s, ok := errors.AsType[*stop](err); ok {
		return s.class
	}
	return ""
}
