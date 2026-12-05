package openai

import (
	"cmp"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/ryanaldo34/tacklr/session"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/provider"
)

type apiErrorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Type    string `json:"type"`
}

type incompleteDetail struct {
	Reason string `json:"reason"`
}

// classifyProviderFailure is the error of an HTTP error answer: its
// error object's message, code and type, or the body when it has none.
// High-confidence refusal and limit signals wrap the session stop-reason
// sentinels; everything else is *provider.APIStatusError.
func classifyProviderFailure(status int, body []byte) error {
	var answer struct {
		Error apiErrorDetail `json:"error"`
	}
	_ = json.Unmarshal(body, &answer)
	e := answer.Error
	return classifyAPIStatus(&provider.APIStatusError{Status: status, Body: cmp.Or(e.Message, string(body)), Code: e.Code}, e.Type)
}

// classifyAPIStatus applies refusal/max-token signals to a structured provider error.
func classifyAPIStatus(apiErr *provider.APIStatusError, errType string) error {
	lower := strings.ToLower(apiErr.Body + " " + apiErr.Code + " " + errType)
	if isRefusalSignal(lower) {
		return fmt.Errorf("%w: %w", session.ErrModelRefused, apiErr)
	}
	if isContextLengthSignal(lower) {
		return fmt.Errorf("%w: %w", session.ErrContextLength, apiErr)
	}
	if isMaxTokensSignal(lower) {
		return fmt.Errorf("%w: %w", session.ErrMaxTokens, apiErr)
	}
	return apiErr
}

// classifyIncompleteReason is the error of an incomplete response with a
// reason: a stop-reason sentinel when the reason is known.
func classifyIncompleteReason(reason string) error {
	r := strings.ToLower(strings.TrimSpace(reason))
	if isMaxTokensSignal(r) {
		return fmt.Errorf("%w: response incomplete (%s)", session.ErrMaxTokens, reason)
	}
	if isRefusalSignal(r) {
		return fmt.Errorf("%w: response incomplete (%s)", session.ErrModelRefused, reason)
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

// functionTool is a Responses function tool. A namespaced tool is named
// namespace__name: the API rejects '.' in a name.
type functionTool struct {
	Type        string         `json:"type"`
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Strict      bool           `json:"strict"`
	Parameters  map[string]any `json:"parameters"`
}

func functionTools(tools []*tacklr.Tool) []functionTool {
	defs := make([]functionTool, len(tools))
	for i, t := range tools {
		defs[i] = functionTool{Type: "function", Name: t.QualifiedName(), Description: t.Description(), Strict: t.Strict(), Parameters: t.Parameters()}
	}
	return defs
}

type countTokensRequest struct {
	Model string          `json:"model"`
	Input json.RawMessage `json:"input"`
	Tools json.RawMessage `json:"tools,omitempty"`
}

type responsesRequest struct {
	Model          string              `json:"model"`
	Input          json.RawMessage     `json:"input"`
	Tools          json.RawMessage     `json:"tools,omitempty"`
	ToolChoice     string              `json:"tool_choice,omitempty"`
	Stream         bool                `json:"stream,omitempty"`
	Reasoning      *reasoningDetail    `json:"reasoning,omitempty"`
	PromptCacheKey string              `json:"prompt_cache_key,omitempty"`
	PromptCache    *promptCacheOptions `json:"prompt_cache_options,omitempty"`
	// Provider pins OpenRouter's routing to specific provider slugs.
	Provider *providerPreferences `json:"provider,omitempty"`
	// Include asks the provider for extra output fields. reasoning.encrypted_content
	// is required to replay reasoning items statelessly (OpenAI ZDR / Azure store=false).
	Include []string `json:"include,omitempty"`
}

// providerPreferences is OpenRouter's provider routing block. Only restricts
// routing to the listed slugs; AllowFallbacks false makes an unavailable
// provider fail the request instead of silently using another one.
type providerPreferences struct {
	Only           []string `json:"only,omitempty"`
	AllowFallbacks bool     `json:"allow_fallbacks"`
}

// promptCacheOptions is GPT-5.6+ Responses cache policy. Not sent to xAI
// (ModelRequest has no this field; extra properties can 400).
type promptCacheOptions struct {
	Mode string `json:"mode"`
	TTL  string `json:"ttl,omitempty"`
}

type promptCacheBreakpoint struct {
	Mode string `json:"mode"`
}

// reasoningDetail is the Responses API reasoning config.
// Azure OpenAI / Foundry and OpenAI stream shareable thought text via
// response.reasoning_summary_text.delta when Summary is set (e.g. "auto").
type reasoningDetail struct {
	Effort  string `json:"effort,omitempty"`
	Summary string `json:"summary,omitempty"`
}

// easyInputRequest is a plain string content message (text-only turns).
type easyInputRequest struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// multiInputRequest is a user message with typed content parts (vision / files).
type multiInputRequest struct {
	Role    string `json:"role"`
	Content []any  `json:"content"`
}

// Responses API content parts (array form of message content).
type inputTextPart struct {
	Type                  string                 `json:"type"` // input_text
	Text                  string                 `json:"text"`
	PromptCacheBreakpoint *promptCacheBreakpoint `json:"prompt_cache_breakpoint,omitempty"`
}

// inputImagePart: image_url is a string data/https URL (not a nested object).
type inputImagePart struct {
	Type     string `json:"type"` // input_image
	ImageURL string `json:"image_url"`
	Detail   string `json:"detail,omitempty"`
}

type inputFilePart struct {
	Type     string `json:"type"` // input_file
	Filename string `json:"filename,omitempty"`
	FileData string `json:"file_data,omitempty"`
	FileID   string `json:"file_id,omitempty"`
}

type functionCallInputRequest struct {
	Type string `json:"type"`
	// Pairing uses call_id. Provider item ids (fc_…) are output identifiers and
	// are not re-submitted as input (Responses multi-turn tool history).
	CallID    string `json:"call_id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
	// Lifecycle status for completed tool turns in multi-turn input.
	Status string `json:"status"`
}

type functionCallOutputRequest struct {
	Type   string `json:"type"`
	CallID string `json:"call_id"`
	Output any    `json:"output"`
	Status string `json:"status"`
}

// reasoningInputRequest is a Responses API reasoning item for multi-turn history.
// OpenAI / Azure Foundry require `summary` on input reasoning items (even when
// empty). Omitting it yields missing_required_parameter on models like GPT Luna.
// Do not send output-only fields such as status — unknown_parameter on input.
//
// `id` is a store lookup unless encrypted_content is present. Stateless clients
// (Azure default store=false, OpenAI ZDR) must send encrypted_content with the
// original item id; an id alone is "Item with id 'rs_…' not found".
type reasoningInputRequest struct {
	Type string `json:"type"`
	ID   string `json:"id,omitempty"`
	// EncryptedContent is the provider ciphertext from include=reasoning.encrypted_content.
	EncryptedContent string `json:"encrypted_content,omitempty"`
	// Summary is required on the wire; never omit (use empty slice, not null).
	Summary []reasoningSummaryPart `json:"summary"`
}

type reasoningSummaryPart struct {
	Type string `json:"type"`
	Text string `json:"text"`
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
