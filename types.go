package tacklr

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Shared errors and the inference contract (Model) for harness hosts.

// Coarse categories for errors.Is. Wrap a specific message at the call site
// (fmt.Errorf("tool %q: %w", name, ErrNotFound)) instead of a sentinel per
// situation. Named sentinels below are distinct handling branches, not children
// of these categories.
//
// ErrCorrection is a model-facing tool failure: Error() is the correction the model
// should follow. Construct with Correction(cause, msg). Distinct from ErrFailed
// (harness/runtime). errors.Is matches both ErrCorrection and cause.
var (
	ErrNotFound    = errors.New("not found")
	ErrInvalid     = errors.New("invalid")
	ErrFailed      = errors.New("failed")
	ErrCorrection  = errors.New("correction")
	ErrAuthExpired = mount.ErrAuthExpired
)

var (
	ErrApiKeyNotSet = errors.New("api key not set")
	ErrModelNotSet  = errors.New("model not set")
	ErrUnknownModel = errors.New("unknown model")
	// ErrCannotCount is a CountTokens error: the provider has no way to
	// count a request's tokens. The harness then sizes requests from the
	// input tokens the provider reports for each response.
	ErrCannotCount          = errors.New("the model cannot count tokens")
	ErrToolTimeout          = errors.New("tool timed out")
	ErrToolPermissionDenied = errors.New("tool permission denied")
)

// ErrNetwork is a transport failure: the dial, the read, a timeout, or an
// upstream 408, 429, or 5xx. Wrap it at the call that hit the network.
// The engine runs a step that failed with it again. Any other error stops
// on the first attempt.
var ErrNetwork = errors.New("network")

// ErrModelRefused, ErrMaxTokens and ErrContextLength are why a model's
// reply ended without an answer, which a client acts on: a refusal, the
// token limit, and a request the provider refused as over the model's
// context window, which is also ErrMaxTokens. The engine names each in the
// failure of the turn it ended.
var (
	ErrModelRefused  error = &modelStop{text: "model refused", class: "refused"}
	ErrMaxTokens     error = &modelStop{text: "max tokens reached", class: "max_tokens"}
	ErrContextLength error = &modelStop{text: "max tokens reached: the request is over the context window", class: "context_length", parent: ErrMaxTokens}
)

// modelStop is a reason a reply ended: its text, the error.type telemetry
// records for it, and the stop it also is.
type modelStop struct {
	text, class string
	parent      error
}

func (e *modelStop) Error() string { return e.text }

func (e *modelStop) Unwrap() error { return e.parent }

// ErrorClass implements telemetry.ClassedError.
func (e *modelStop) ErrorClass() string { return e.class }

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

// ModelRequest is one model request. A strategy holds no per-request
// state: everything a request needs is here, so one strategy is safe to
// share across sessions and calls.
type ModelRequest struct {
	Messages     []*message.Message
	Tools        []*Tool
	SystemPrompt string
	// CacheKey is the session id. A strategy may send it so the provider
	// keeps the session's prompt prefix cached.
	CacheKey string
	// ToolChoiceNone asks the provider to keep the tool definitions on the
	// wire but not call them, so a handoff or a summary sends the same
	// cached prefix as a normal turn.
	ToolChoiceNone bool
	// CachePrefix is how many of Messages are the window's protected
	// prefix (the first user message, and the plan document once there is
	// a plan), which stays the same from request to request: a provider
	// may mark where it ends for its cache.
	CachePrefix int
}

// encodedSize is the size in bytes of what req sends: its system prompt,
// its tools' definitions (toolsSize) and its messages as JSON.
// A byte-level tokenizer gives every token at least one byte, and the
// encoding is larger than a message's framing tokens, so it bounds req's
// input tokens from above.
func (req ModelRequest) encodedSize() int {
	return len(req.SystemPrompt) + toolsSize(req.Tools) + messagesSize(req.Messages)
}

// fingerprint is a hash of what req sends before its messages: its system
// prompt and its tools' names, descriptions and argument schemas.
func (req ModelRequest) fingerprint() string {
	h := sha256.New()
	_, _ = io.WriteString(h, req.SystemPrompt)
	for _, t := range req.Tools {
		params, _ := json.Marshal(t.parameters)
		_, _ = fmt.Fprintf(h, "\x00%s\x00%s\x00%s", t.QualifiedName(), t.description, params)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Model is the model provider interface used by the harness.
// Model and endpoint settings (the fluent With* builders) live on concrete
// providers such as *openai.Model; everything per request
// is in ModelRequest.
type Model interface {
	// Invoke sends req and returns the model's reply once it ended,
	// giving emit each piece of its text as it streams. Its error is any
	// failure, a request the client cannot send included; errors.Is finds
	// the stop-reason sentinels (ErrModelRefused, ErrMaxTokens,
	// ErrContextLength) in it, and ctx's error once ctx ended.
	Invoke(ctx context.Context, req ModelRequest, emit func(Delta)) (Reply, error)
	// CountTokens counts what Invoke would send for req, with the provider.
	// A provider that cannot count returns an error that wraps
	// ErrCannotCount. Invoke reports a request the provider refused as over
	// the context window with ErrContextLength.
	CountTokens(ctx context.Context, req ModelRequest) (int, error)
	MaxContextWindow() (int, error)
	// ModelTelemetryIdentity names the provider and model for model spans.
	ModelTelemetryIdentity() telemetry.ModelIdentity
	// SupportsMIME reports whether the currently selected model accepts the
	// given MIME type as user input. Empty and text/* are always true.
	// Probe representatives for ads (e.g. image/png); do not enumerate all types.
	SupportsMIME(mimeType string) bool
}

// UnsupportedMIMEs returns mimes for which s.SupportsMIME is false (first-seen order).
func UnsupportedMIMEs(s Model, mimes []string) []string {
	var bad []string
	for _, m := range mimes {
		m = message.NormalizeMIME(m)
		if !slices.Contains(bad, m) && !s.SupportsMIME(m) {
			bad = append(bad, m)
		}
	}
	return bad
}

// Job is one running job of the current session: a finished one leaves
// the list when its result arrives, and a specialist child waiting for
// input still runs. Name is its specialist.
type Job struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// JobRequest is Schedule input. Name is a registered specialist.
type JobRequest struct {
	Name string
	Task string
	// Wait makes the call wait for the job: the job's output is the call's
	// result. Without it the call goes on, and the output arrives later as
	// an inbox message.
	Wait bool
}
