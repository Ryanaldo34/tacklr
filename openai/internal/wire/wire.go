// Package wire is the OpenAI Responses API as openai sends and reads it:
// the request, its input items and tools, and the stream events of the
// response. openai/openaitest speaks the same types.
package wire

import "encoding/json"

// Request is a Responses request.
type Request struct {
	Model          string        `json:"model"`
	Input          []any         `json:"input"`
	Tools          []Tool        `json:"tools,omitempty"`
	ToolChoice     string        `json:"tool_choice,omitempty"`
	Stream         bool          `json:"stream,omitempty"`
	Reasoning      *Reasoning    `json:"reasoning,omitempty"`
	PromptCacheKey string        `json:"prompt_cache_key,omitempty"`
	PromptCache    *PromptCache  `json:"prompt_cache_options,omitempty"`
	Provider       *ProviderOnly `json:"provider,omitempty"`
	// Include asks for reasoning.encrypted_content, which replays
	// reasoning items statelessly (OpenAI ZDR, Azure store=false).
	Include []string `json:"include,omitempty"`
}

// CountRequest is a /responses/input_tokens request.
type CountRequest struct {
	Model string `json:"model"`
	Input []any  `json:"input"`
	Tools []Tool `json:"tools,omitempty"`
}

// ProviderOnly pins OpenRouter's routing to the listed provider slugs,
// with fallbacks off, so an unavailable provider fails the request.
type ProviderOnly struct {
	Only           []string `json:"only,omitempty"`
	AllowFallbacks bool     `json:"allow_fallbacks"`
}

// PromptCache is the GPT-5.6+ cache policy.
type PromptCache struct {
	Mode string `json:"mode"`
	TTL  string `json:"ttl,omitempty"`
}

// Breakpoint marks where a cacheable prefix ends.
type Breakpoint struct {
	Mode string `json:"mode"`
}

// Reasoning is the reasoning config: its effort, and the summary that
// streams thought text as response.reasoning_summary_text.delta.
type Reasoning struct {
	Effort  string `json:"effort,omitempty"`
	Summary string `json:"summary,omitempty"`
}

// Tool is a function tool. A namespaced tool is named namespace__name:
// the API rejects '.' in a name.
type Tool struct {
	Type        string         `json:"type"`
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Strict      bool           `json:"strict"`
	Parameters  map[string]any `json:"parameters"`
}

// TextMessage is a message whose content is plain text.
type TextMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// PartsMessage is a message whose content is typed parts (InputText,
// InputImage, InputFile).
type PartsMessage struct {
	Role    string `json:"role"`
	Content []any  `json:"content"`
}

// InputText is a text part.
type InputText struct {
	Type       string      `json:"type"`
	Text       string      `json:"text"`
	Breakpoint *Breakpoint `json:"prompt_cache_breakpoint,omitempty"`
}

// InputImage is an image part: its data or https URL.
type InputImage struct {
	Type     string `json:"type"`
	ImageURL string `json:"image_url"`
	Detail   string `json:"detail,omitempty"`
}

// InputFile is a file part.
type InputFile struct {
	Type     string `json:"type"`
	Filename string `json:"filename,omitempty"`
	FileData string `json:"file_data,omitempty"`
	FileID   string `json:"file_id,omitempty"`
}

// FunctionCall is a function call item, in the input and in the output.
// Calls and their outputs pair by CallID.
type FunctionCall struct {
	Type      string `json:"type"`
	CallID    string `json:"call_id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
	Status    string `json:"status"`
}

// FunctionCallOutput is a call's result: text, or the text parts of a
// cache breakpoint.
type FunctionCallOutput struct {
	Type   string `json:"type"`
	CallID string `json:"call_id"`
	Output any    `json:"output"`
	Status string `json:"status"`
}

// ReasoningItem is a reasoning item. As input it needs Summary, empty
// when it has none, and an ID only with its EncryptedContent: an ID alone
// is a store lookup, which stateless providers refuse. As output it may
// carry plain Content instead of a summary.
type ReasoningItem struct {
	Type             string        `json:"type"`
	ID               string        `json:"id,omitempty"`
	EncryptedContent string        `json:"encrypted_content,omitempty"`
	Summary          []SummaryPart `json:"summary"`
	Content          []SummaryPart `json:"content,omitempty"`
}

// SummaryPart is a piece of a reasoning item's text.
type SummaryPart struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// OutputMessage is a message item of the output.
type OutputMessage struct {
	Type    string       `json:"type"`
	ID      string       `json:"id"`
	Status  string       `json:"status"`
	Content []OutputPart `json:"content"`
}

// OutputPart is a piece of an output message: output_text or refusal.
type OutputPart struct {
	Type    string `json:"type"`
	Text    string `json:"text,omitempty"`
	Refusal string `json:"refusal,omitempty"`
}

// Event is a stream event, with the fields of its terminal forms: a
// response that completed, stopped incomplete or failed, and an error.
type Event struct {
	Type              string            `json:"type"`
	Delta             string            `json:"delta,omitempty"`
	Item              json.RawMessage   `json:"item,omitempty"`
	ItemID            string            `json:"item_id,omitempty"`
	Response          Response          `json:"response,omitzero"`
	IncompleteDetails *IncompleteDetail `json:"incomplete_details,omitempty"`
	Error             *APIError         `json:"error,omitempty"`
	Reason            string            `json:"reason,omitempty"`
}

// Response is the response of a terminal event.
type Response struct {
	Status            string            `json:"status,omitempty"`
	IncompleteDetails *IncompleteDetail `json:"incomplete_details,omitempty"`
	Error             *APIError         `json:"error,omitempty"`
	ErrorCode         string            `json:"error_code,omitempty"`
	ErrorMessage      string            `json:"error_message,omitempty"`
	Usage             *Usage            `json:"usage,omitempty"`
}

// Usage is a response's token usage.
type Usage struct {
	InputTokens         int            `json:"input_tokens"`
	OutputTokens        int            `json:"output_tokens"`
	InputTokensDetails  *InputDetails  `json:"input_tokens_details,omitempty"`
	OutputTokensDetails *OutputDetails `json:"output_tokens_details,omitempty"`
	ReasoningTokens     int            `json:"reasoning_tokens,omitempty"`
}

// InputDetails are the cached input tokens of a response.
type InputDetails struct {
	CachedTokens     int `json:"cached_tokens"`
	CacheWriteTokens int `json:"cache_write_tokens"`
}

// OutputDetails are the reasoning tokens of a response.
type OutputDetails struct {
	ReasoningTokens int `json:"reasoning_tokens"`
}

// IncompleteDetail is why a response stopped incomplete.
type IncompleteDetail struct {
	Reason string `json:"reason"`
}

// APIError is an error object, of an HTTP error answer or of a failed
// response.
type APIError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Type    string `json:"type"`
}
