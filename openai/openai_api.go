package openai

import (
	"cmp"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/provider"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/openai/internal/wire"
)

// classifyProviderFailure is the error of an HTTP error answer: its
// error object's message, code and type, or the body when it has none.
// High-confidence refusal and limit signals wrap the session stop-reason
// sentinels; everything else is *provider.APIStatusError.
func classifyProviderFailure(status int, body []byte) error {
	var answer struct {
		Error wire.APIError `json:"error"`
	}
	_ = json.Unmarshal(body, &answer)
	e := answer.Error
	return classifyAPIStatus(&provider.APIStatusError{Status: status, Body: cmp.Or(e.Message, string(body)), Code: e.Code}, e.Type)
}

// classifyAPIStatus applies refusal/max-token signals to a structured provider error.
func classifyAPIStatus(apiErr *provider.APIStatusError, errType string) error {
	lower := strings.ToLower(apiErr.Body + " " + apiErr.Code + " " + errType)
	if isRefusalSignal(lower) {
		return fmt.Errorf("%w: %w", model.ErrModelRefused, apiErr)
	}
	if isContextLengthSignal(lower) {
		return fmt.Errorf("%w: %w", model.ErrContextLength, apiErr)
	}
	if isMaxTokensSignal(lower) {
		return fmt.Errorf("%w: %w", model.ErrMaxTokens, apiErr)
	}
	return apiErr
}

// classifyIncompleteReason is the error of an incomplete response with a
// reason: a stop-reason sentinel when the reason is known.
func classifyIncompleteReason(reason string) error {
	r := strings.ToLower(strings.TrimSpace(reason))
	if isMaxTokensSignal(r) {
		return fmt.Errorf("%w: response incomplete (%s)", model.ErrMaxTokens, reason)
	}
	if isRefusalSignal(r) {
		return fmt.Errorf("%w: response incomplete (%s)", model.ErrModelRefused, reason)
	}
	return fmt.Errorf("response incomplete (%s)", reason)
}

func isRefusalSignal(lower string) bool {
	return strings.Contains(lower, "content_filter") ||
		strings.Contains(lower, "content filter") ||
		strings.Contains(lower, "refusal") ||
		strings.Contains(lower, "refused") ||
		strings.Contains(lower, "invalid_prompt")
}

// isContextLengthSignal reports a request refused as over the context
// window.
func isContextLengthSignal(lower string) bool {
	return strings.Contains(lower, "maximum context length") ||
		strings.Contains(lower, "context_length_exceeded") ||
		strings.Contains(lower, "context length") ||
		strings.Contains(lower, "context window")
}

func isMaxTokensSignal(lower string) bool {
	return strings.Contains(lower, "max_output_tokens") ||
		strings.Contains(lower, "max_tokens") ||
		strings.Contains(lower, "token limit") ||
		(strings.Contains(lower, "finish_reason") && strings.Contains(lower, "length"))
}

// functionTools are the tools of a request on the wire.
func functionTools(tools []model.ToolDef) []wire.Tool {
	defs := make([]wire.Tool, len(tools))
	for i, t := range tools {
		defs[i] = wire.Tool{Type: "function", Name: t.Name, Description: t.Description, Strict: t.Strict, Parameters: t.Parameters}
	}
	return defs
}

// contextWindows are the context windows of model id prefixes, the most
// specific first.
var contextWindows = []struct {
	prefix string
	tokens int
}{
	{"gpt-5.4-mini", 400_000},
	{"gpt-5.4-nano", 400_000},
	{"gpt-5", 1_000_000},
	{"o1", 200_000},
	{"o3", 200_000},
	{"o4", 200_000},
}
