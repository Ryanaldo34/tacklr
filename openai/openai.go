package openai

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/ryanaldo34/tacklr/session"

	"github.com/ryanaldo34/tacklr/message"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/provider"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// Model holds only model and endpoint settings; each
// request carries its own prompt and cache key, so one is safe to share.
type Model struct {
	apiKey string
	model  string
	// reasoning effort: "low" | "medium" | "high" (provider-specific).
	reasoning string
	// reasoningSummary: "auto" | "concise" | "detailed". Empty omits the field.
	// Required for Azure OpenAI/Foundry to stream response.reasoning_summary_text.delta.
	reasoningSummary string
	httpClient       *http.Client
	baseURL          string
	// promptCacheFor overrides cache-profile resolution when non-nil.
	// NewOpenRouter pins OpenRouter's key-only profile here.
	promptCacheFor func(model, baseURL, key string) promptCache
	// providerOnly pins routing to these provider slugs with fallbacks off.
	// Empty leaves provider choice to the endpoint.
	providerOnly []string
}

var (
	// ErrIncompleteStream is a stream that closed before its terminal event.
	ErrIncompleteStream = provider.ErrIncompleteStream
	// ErrMalformedStream is a stream event that is not valid JSON.
	ErrMalformedStream = provider.ErrMalformedStream
)

// promptCache resolves the cache profile for this strategy's model and
// endpoint and the request's cache key (prompt_cache_key, and
// x-grok-conv-id on xAI). A strategy may pin its own profile.
func (s *Model) promptCache(key string) promptCache {
	key = strings.TrimSpace(key)
	if s.promptCacheFor != nil {
		return s.promptCacheFor(s.model, s.baseURL, key)
	}
	return newPromptCache(s.model, s.baseURL, key)
}

// New is a model client over client, whose requests carry their trace
// context (W3C traceparent), so a gateway before the provider continues
// the turn's trace. A nil client is http.DefaultClient's settings.
func New(client *http.Client) *Model {
	c := http.Client{}
	if client != nil {
		c = *client
	}
	c.Transport = telemetry.Transport(c.Transport)
	return &Model{
		httpClient: &c,
		baseURL:    "https://api.openai.com/v1",
	}
}

func (s *Model) WithApiKey(key string) *Model {
	s.apiKey = key
	return s
}

func (s *Model) WithModel(model string) *Model {
	s.model = model
	return s
}

// ModelTelemetryIdentity names the provider and model for model spans.
func (s *Model) ModelTelemetryIdentity() telemetry.ModelIdentity {
	return telemetry.NewModelIdentity(s.model, s.baseURL)
}

func (s *Model) WithURL(url string) *Model {
	s.baseURL = url
	return s
}

// WithProviderOnly pins OpenRouter routing to the given provider slugs and
// disables fallbacks. Endpoints that ignore provider routing are unaffected.
func (s *Model) WithProviderOnly(slugs ...string) *Model {
	s.providerOnly = slugs
	return s
}

func (s *Model) WithReasoningLevel(level string) *Model {
	s.reasoning = level
	// Default summary so Azure OpenAI / OpenAI stream thought deltas as
	// response.reasoning_summary_text.delta (mapped to session.EventReasoning).
	if level != "" && s.reasoningSummary == "" {
		s.reasoningSummary = "auto"
	}
	return s
}

// WithReasoningSummary sets reasoning.summary on Responses API requests
// ("auto", "concise", "detailed"). Empty clears it.
func (s *Model) WithReasoningSummary(summary string) *Model {
	s.reasoningSummary = summary
	return s
}

// SupportsMIME implements tacklr.Model for the selected model id.
func (s *Model) SupportsMIME(mimeType string) bool {
	return modelSupportsMIME(s.model, mimeType)
}

func (s *Model) MaxContextWindow() (int, error) {
	if limit, ok := modelContextLimits[s.model]; ok {
		return limit, nil
	}
	prefixes := []string{
		"o1-",
		"o3-",
		"o4-",
		"gpt-5",
	}
	for _, prefix := range prefixes {
		if strings.HasPrefix(s.model, prefix) {
			if strings.HasPrefix(s.model, "o1") || strings.HasPrefix(s.model, "o3") || strings.HasPrefix(s.model, "o4") {
				return 200000, nil
			}
			if strings.HasPrefix(s.model, "gpt-5") {
				return 1000000, nil
			}
		}
	}
	return 0, fmt.Errorf("max context window: unknown model %q: %w", s.model, tacklr.ErrUnknownModel)
}

// CountTokens counts req's input tokens with /responses/input_tokens. A
// provider without the endpoint (Azure OpenAI, local servers) fails with
// tacklr.ErrCannotCount.
func (s *Model) CountTokens(ctx context.Context, req tacklr.ModelRequest) (int, error) {
	if err := provider.Ready(s.apiKey, s.model); err != nil {
		return 0, err
	}
	_, input, tools := requestInput(req, s.promptCache(req.CacheKey))
	return provider.Count(ctx, s.post("/responses/input_tokens", countTokensRequest{Model: s.model, Input: input, Tools: tools}, nil))
}

// Invoke streams one response to req.
func (s *Model) Invoke(ctx context.Context, req tacklr.ModelRequest) (chan tacklr.LLMResponseChunk, error) {
	if err := provider.Ready(s.apiKey, s.model); err != nil {
		return nil, err
	}
	cache := s.promptCache(req.CacheKey)
	items, input, tools := requestInput(req, cache)
	body := responsesRequest{
		Model:   s.model,
		Input:   input,
		Tools:   tools,
		Stream:  true,
		Include: []string{"reasoning.encrypted_content"},
	}
	if len(s.providerOnly) > 0 {
		body.Provider = &providerPreferences{Only: s.providerOnly}
	}
	if tacklr.ToolChoiceNone(ctx) {
		body.ToolChoice = "none"
	}
	cache.apply(&body)
	if s.reasoning != "" || s.reasoningSummary != "" {
		body.Reasoning = &reasoningDetail{Effort: s.reasoning, Summary: s.reasoningSummary}
	}
	chunks := provider.NewChunks(ctx)
	r := &reader{chunks: chunks}
	provider.Stream(ctx, chunks, s.post("/responses", body, cache.headers), summarizeInputItems(items), r.handle)
	return chunks.C, nil
}

// post is body sent to path of the provider, authorized with the API key,
// with the headers that header adds.
func (s *Model) post(path string, body any, header func(http.Header)) provider.Request {
	h := http.Header{"Authorization": {"Bearer " + s.apiKey}}
	if header != nil {
		header(h)
	}
	raw, _ := json.Marshal(body)
	return provider.Request{
		Client:   s.httpClient,
		URL:      strings.TrimRight(s.baseURL, "/") + path,
		Header:   h,
		Body:     raw,
		Classify: classifyProviderFailure,
	}
}

// requestInput is req's Responses input items, the items as one JSON array,
// and its tools as JSON (nil when it has none). Each item is JSON that
// json.Marshal built, so the array always encodes.
func requestInput(req tacklr.ModelRequest, cache promptCache) (items []json.RawMessage, input, tools json.RawMessage) {
	items = marshalMessagesToInput(req.Messages, req.SystemPrompt, cache.breakpoints())
	input, _ = json.Marshal(items)
	if len(req.Tools) > 0 {
		tools, _ = json.Marshal(functionTools(req.Tools))
	}
	return items, input, tools
}

// event is a Responses API stream event, with the fields of its terminal
// forms: a response that completed, stopped incomplete or failed, and an
// error.
type event struct {
	Type     string          `json:"type"`
	Delta    string          `json:"delta"`
	Item     json.RawMessage `json:"item"`
	ItemID   string          `json:"item_id"`
	Response struct {
		Status            string            `json:"status"`
		IncompleteDetails *incompleteDetail `json:"incomplete_details"`
		Error             *apiErrorDetail   `json:"error"`
		ErrorCode         string            `json:"error_code"`
		ErrorMessage      string            `json:"error_message"`
		Usage             *struct {
			InputTokens        int `json:"input_tokens"`
			OutputTokens       int `json:"output_tokens"`
			InputTokensDetails *struct {
				CachedTokens     int `json:"cached_tokens"`
				CacheWriteTokens int `json:"cache_write_tokens"`
			} `json:"input_tokens_details"`
			OutputTokensDetails *struct {
				ReasoningTokens int `json:"reasoning_tokens"`
			} `json:"output_tokens_details"`
			ReasoningTokens int `json:"reasoning_tokens"`
		} `json:"usage"`
	} `json:"response"`
	IncompleteDetails *incompleteDetail `json:"incomplete_details"`
	Error             *apiErrorDetail   `json:"error"`
	Reason            string            `json:"reason"`
}

// reader turns a Responses API event stream into response chunks. Text
// in output_text is always a message chunk: DeepSeek on Foundry streams
// its thinking there, in <think> tags, which clients already handle.
type reader struct {
	chunks provider.Chunks
	item   string
}

// handle applies one event. It is true when the stream ended, and its
// error is the stream's failure.
func (r *reader) handle(ev event) (bool, error) {
	id := cmp.Or(ev.ItemID, r.item)
	switch ev.Type {
	case "response.output_item.added":
		var item struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(ev.Item, &item) == nil {
			r.item = item.ID
		}
	case "response.output_text.delta":
		r.delta(session.EventMessage, id, ev.Delta)
	case "response.reasoning_text.delta", "response.reasoning_summary_text.delta":
		r.delta(session.EventReasoning, id, ev.Delta)
	case "response.output_item.done":
		if err := r.complete(ev.Item); err != nil {
			return true, err
		}
	case "error", "response.incomplete", "response.failed":
		return true, terminalError(ev)
	case "response.completed":
		switch ev.Response.Status {
		case "incomplete", "failed", "cancelled":
			return true, terminalError(ev)
		}
		var usage tacklr.LLMResponseChunk
		if u := ev.Response.Usage; u != nil {
			usage.InputTokens, usage.OutputTokens = u.InputTokens, u.OutputTokens
			usage.ReasoningTokens = u.ReasoningTokens
			if d := u.OutputTokensDetails; d != nil && d.ReasoningTokens > 0 {
				usage.ReasoningTokens = d.ReasoningTokens
			}
			if d := u.InputTokensDetails; d != nil {
				usage.CachedTokens, usage.CacheWriteTokens = d.CachedTokens, d.CacheWriteTokens
			}
		}
		usage.Type, usage.IsComplete = session.EventComplete, true
		r.chunks.Send(usage)
		return true, nil
	}
	return false, nil
}

func (r *reader) delta(t session.EventType, id, text string) {
	if text != "" {
		r.chunks.Send(tacklr.LLMResponseChunk{Type: t, MessageId: id, Content: text})
	}
}

// terminalError is the error of an event that ended the response without
// a usable answer: a stop-reason sentinel when its reason is known, else
// the provider's error.
func terminalError(ev event) error {
	detail := cmp.Or(ev.Response.IncompleteDetails, ev.IncompleteDetails, &incompleteDetail{})
	if reason := cmp.Or(strings.TrimSpace(detail.Reason), strings.TrimSpace(ev.Reason)); reason != "" {
		return classifyIncompleteReason(reason)
	}
	failed := &APIStatusError{Status: http.StatusOK}
	switch e := cmp.Or(ev.Response.Error, ev.Error); {
	case e != nil:
		failed.Body, failed.Code = cmp.Or(e.Message, e.Type), e.Code
	default:
		failed.Body, failed.Code = ev.Response.ErrorMessage, ev.Response.ErrorCode
	}
	if strings.TrimSpace(failed.Body) == "" {
		failed.Body = fmt.Sprintf("stream ended without a usable response; status=%s; event=%s", ev.Response.Status, ev.Type)
	}
	return classifyAPIStatus(failed, "")
}

// complete sends a finished output item. A message that only refuses is
// the stream's error.
func (r *reader) complete(raw json.RawMessage) error {
	var typeHolder struct {
		Type string `json:"type"`
	}
	_ = json.Unmarshal(raw, &typeHolder)
	switch typeHolder.Type {
	case "message":
		var msg struct {
			ID      string `json:"id"`
			Status  string `json:"status"`
			Content []struct {
				Type    string `json:"type"`
				Refusal string `json:"refusal"`
				Text    string `json:"text"`
			} `json:"content"`
		}
		_ = json.Unmarshal(raw, &msg)
		// Refusal-only completed message → terminal stop reason, not end_turn.
		if isRefusalMessage(msg.Content) {
			return fmt.Errorf("%w: %s", session.ErrModelRefused, refusalText(msg.Content))
		}
		var text strings.Builder
		for _, c := range msg.Content {
			if c.Type == "output_text" {
				text.WriteString(c.Text)
			}
		}
		r.chunks.Send(tacklr.LLMResponseChunk{Type: session.EventMessage, MessageId: msg.ID, Content: text.String(), IsComplete: true})
	case "function_call":
		r.functionCall(raw)
	case "reasoning":
		r.reasoning(raw)
	}
	return nil
}

func isRefusalMessage(parts []struct {
	Type    string `json:"type"`
	Refusal string `json:"refusal"`
	Text    string `json:"text"`
}) bool {
	if len(parts) == 0 {
		return false
	}
	sawRefusal := false
	for _, p := range parts {
		switch p.Type {
		case "refusal":
			sawRefusal = true
		case "output_text":
			if strings.TrimSpace(p.Text) != "" {
				return false
			}
		}
	}
	return sawRefusal
}

func refusalText(parts []struct {
	Type    string `json:"type"`
	Refusal string `json:"refusal"`
	Text    string `json:"text"`
}) string {
	for _, p := range parts {
		if p.Type == "refusal" && p.Refusal != "" {
			return p.Refusal
		}
	}
	return "model refused"
}

func (r *reader) functionCall(raw json.RawMessage) {
	var fc struct {
		ID        string `json:"id"`
		CallID    string `json:"call_id"`
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
		Status    string `json:"status"`
	}
	if err := json.Unmarshal(raw, &fc); err != nil {
		return
	}
	namespace, name := "", fc.Name
	if ns, n, ok := strings.Cut(fc.Name, "__"); ok {
		namespace, name = ns, n
	}
	// llama.cpp (and some local servers) only set call_id; OpenAI often sets both.
	// Normalize so the tool call ID / harness CurrentToolCallID are never empty when
	// either field is present.
	id := fc.ID
	callID := fc.CallID
	if id == "" {
		id = callID
	}
	if callID == "" {
		callID = id
	}
	r.chunks.Send(tacklr.LLMResponseChunk{
		Type: session.EventFunctionCall,
		ToolCalls: []message.ToolCall{{
			ID:        id,
			Type:      "function_call",
			CallID:    callID,
			Name:      name,
			Namespace: namespace,
			Arguments: fc.Arguments,
			Status:    fc.Status,
		}},
		IsComplete: fc.Status == "completed",
	})
}

func (r *reader) reasoning(raw json.RawMessage) {
	var reasoning struct {
		ID               string `json:"id"`
		EncryptedContent string `json:"encrypted_content"`
		Summary          []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"summary"`
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(raw, &reasoning); err != nil {
		return
	}
	// Prefer client-visible summary; fall back to plain reasoning_text when present.
	var text strings.Builder
	for _, p := range reasoning.Summary {
		if p.Text == "" {
			continue
		}
		if p.Type == "" || p.Type == "summary_text" {
			text.WriteString(p.Text)
		}
	}
	if text.Len() == 0 {
		for _, p := range reasoning.Content {
			if p.Text == "" {
				continue
			}
			if p.Type == "" || p.Type == "reasoning_text" {
				text.WriteString(p.Text)
			}
		}
	}
	r.chunks.Send(tacklr.LLMResponseChunk{
		Type:             session.EventReasoning,
		MessageId:        reasoning.ID,
		Content:          text.String(),
		EncryptedContent: reasoning.EncryptedContent,
		IsComplete:       true,
	})
}

func marshalMessagesToInput(messages []*message.Message, systemPrompt string, stampBreakpoints bool) []json.RawMessage {
	// Responses API requires each function_call to be immediately followed by its
	// function_call_output (same call_id). Parallel tool batches must interleave
	// call→output, not emit all calls then all outputs.
	paired := make(map[*message.Message]bool)
	var items []json.RawMessage
	lastToolOut := -1

	// v is an input type of this package, which always encodes.
	appendJSON := func(v any) {
		b, _ := json.Marshal(v)
		items = append(items, b)
	}

	if text := strings.TrimSpace(systemPrompt); text != "" {
		if stampBreakpoints {
			appendJSON(multiInputRequest{
				Role: string(message.RoleDeveloper),
				Content: []any{inputTextPart{
					Type: "input_text", Text: text,
					PromptCacheBreakpoint: &promptCacheBreakpoint{Mode: "explicit"},
				}},
			})
		} else {
			appendJSON(easyInputRequest{Role: string(message.RoleDeveloper), Content: text})
		}
	}

	takeToolOutput := func(tc message.ToolCall) *message.Message {
		wire, key := tc.WireID(), tc.Key()
		var byKey *message.Message
		for _, m := range messages {
			if m == nil || m.Role != message.RoleTool || paired[m] {
				continue
			}
			// Prefer the Responses call_id. A leftover result keyed by the
			// provider item id (fc_…) must not steal a later call_ result.
			if wire != "" && m.ToolCallID == wire {
				paired[m] = true
				return m
			}
			if byKey == nil && key != "" && m.ToolCallID == key {
				byKey = m
			}
		}
		if byKey != nil {
			paired[byKey] = true
			return byKey
		}
		return nil
	}

	appendFunctionCall := func(tc message.ToolCall) {
		callID := tc.WireID()
		name := tc.Name
		if tc.Namespace != "" {
			name = tc.Namespace + "__" + tc.Name
		}
		args := tc.Arguments
		if args == "" {
			args = "{}"
		}
		status := string(message.StatusCompleted)
		if tc.Status == string(message.StatusInProgress) || tc.Status == string(message.StatusIncomplete) {
			status = tc.Status
		}
		appendJSON(functionCallInputRequest{
			Type:      "function_call",
			CallID:    callID,
			Name:      name,
			Arguments: args,
			Status:    status,
		})
		if out := takeToolOutput(tc); out != nil {
			appendJSON(functionCallOutputRequest{
				Type:   "function_call_output",
				CallID: callID,
				Output: out.Content,
				Status: string(message.StatusCompleted),
			})
			lastToolOut = len(items) - 1
		}
	}

	for _, msg := range messages {
		if msg == nil {
			continue
		}
		switch msg.Role {
		case message.RoleTool:
			if paired[msg] {
				continue
			}
			// Unmatched function_call_output is an invalid_request_error
			// ("No tool call found for function call output"). Drop it.

		case message.RoleUser, message.RoleSystem:
			appendJSON(marshalRoleContent(string(msg.Role), msg))

		case message.RoleDeveloper:
			if stampBreakpoints && tacklr.IsPlanDocument(msg) {
				appendJSON(multiInputRequest{
					Role: string(message.RoleDeveloper),
					Content: []any{inputTextPart{
						Type: "input_text", Text: msg.Content,
						PromptCacheBreakpoint: &promptCacheBreakpoint{Mode: "explicit"},
					}},
				})
			} else {
				appendJSON(marshalRoleContent(string(message.RoleDeveloper), msg))
			}

		case message.RoleReasoning:
			// Responses multi-turn: pass prior reasoning items back with the tool
			// turn. `summary` is required (empty array when none). Do not send
			// status — that is an output field and Azure rejects it on input.
			// Harness Message.Content holds streamed thought; map to summary_text.
			//
			// `id` without encrypted_content is a provider store lookup. OpenAI
			// ZDR and Azure (store=false) then 400 "Item with id 'rs_…' not found".
			// Only send id when we have the ciphertext from include=.
			item := reasoningInputRequest{
				Type:    "reasoning",
				Summary: []reasoningSummaryPart{},
			}
			if enc := strings.TrimSpace(msg.EncryptedContent); enc != "" {
				item.ID = msg.MessageID
				item.EncryptedContent = enc
			}
			if text := strings.TrimSpace(msg.Content); text != "" {
				item.Summary = []reasoningSummaryPart{{
					Type: "summary_text",
					Text: text,
				}}
			}
			appendJSON(item)

		case message.RoleAssistant:
			if msg.Content != "" || len(msg.ContentParts) > 0 {
				appendJSON(marshalRoleContent(string(msg.Role), msg))
			}
			for _, tc := range msg.ToolCalls {
				appendFunctionCall(tc)
			}
		}
	}

	if stampBreakpoints && lastToolOut >= 0 {
		var out functionCallOutputRequest
		if err := json.Unmarshal(items[lastToolOut], &out); err == nil {
			text, _ := out.Output.(string)
			out.Output = []inputTextPart{{
				Type: "input_text", Text: text,
				PromptCacheBreakpoint: &promptCacheBreakpoint{Mode: "explicit"},
			}}
			b, err := json.Marshal(out)
			if err == nil {
				items[lastToolOut] = b
			}
		}
	}

	return items
}

// marshalRoleContent uses string content when there are no multimodal parts;
// otherwise Responses array content (input_text / input_image / input_file).
func marshalRoleContent(role string, msg *message.Message) any {
	if len(msg.ContentParts) == 0 {
		return easyInputRequest{Role: role, Content: msg.Content}
	}
	parts := make([]any, 0, len(msg.ContentParts)+1)
	if t := strings.TrimSpace(msg.Content); t != "" {
		parts = append(parts, inputTextPart{Type: "input_text", Text: t})
	}
	for _, p := range msg.ContentParts {
		switch p.Type {
		case message.ContentTypeInputImage:
			if p.ImageURL == nil || p.ImageURL.URL == "" {
				continue
			}
			parts = append(parts, inputImagePart{
				Type:     "input_image",
				ImageURL: p.ImageURL.URL,
				Detail:   p.ImageURL.Detail,
			})
		case message.ContentTypeInputFile:
			if p.FileData == nil || p.FileData.Data == "" {
				continue
			}
			fd := p.FileData
			filename := fd.Filename
			if filename == "" {
				filename = "document.pdf"
			}
			fileData := fd.Data
			if !strings.HasPrefix(fileData, "data:") {
				fileData = message.DataURL(fd.MIMEType, fileData)
			}
			parts = append(parts, inputFilePart{
				Type:     "input_file",
				Filename: filename,
				FileData: fileData,
				FileID:   fd.FileID,
			})
		}
	}
	if len(parts) == 0 {
		return easyInputRequest{Role: role, Content: msg.Content}
	}
	return multiInputRequest{Role: role, Content: parts}
}

// summarizeInputItems is a short, safe log line of request input shape (types,
// call_ids) for diagnosing provider terminal failures.
func summarizeInputItems(items []json.RawMessage) string {
	parts := make([]string, 0, len(items))
	for i, raw := range items {
		var head struct {
			Type   string `json:"type"`
			Role   string `json:"role"`
			CallID string `json:"call_id"`
			Status string `json:"status"`
			Name   string `json:"name"`
			ID     string `json:"id"`
		}
		_ = json.Unmarshal(raw, &head)
		kind := head.Type
		if kind == "" {
			kind = "message:" + head.Role
		}
		extra := ""
		if head.CallID != "" {
			extra += " call_id=" + head.CallID
		}
		if head.Name != "" {
			extra += " name=" + head.Name
		}
		if head.Status != "" {
			extra += " status=" + head.Status
		}
		if head.ID != "" {
			extra += " id=" + head.ID
		}
		parts = append(parts, fmt.Sprintf("%d:%s%s", i, kind, extra))
		if i >= 24 {
			parts = append(parts, fmt.Sprintf("…+%d more", len(items)-i-1))
			break
		}
	}
	return strings.Join(parts, "; ")
}

// openRouterBaseURL is OpenRouter's OpenAI-compatible base URL. The strategy
// appends the Responses API paths (/responses, /responses/input_tokens) to it.
const openRouterBaseURL = "https://openrouter.ai/api/v1"

// NewOpenRouter returns an OpenAI Responses strategy
// preconfigured for OpenRouter.
//
// OpenRouter validates prompt_cache_options.mode and rejects "implicit", so the
// strategy pins a key-only cache profile: prompt_cache_key is sent, while the
// GPT-5.6 cache options and content-block breakpoints stay off the wire.
func NewOpenRouter(client *http.Client) *Model {
	s := New(client).WithURL(openRouterBaseURL)
	s.promptCacheFor = func(_, _, key string) promptCache {
		return openRouterCache{key: key}
	}
	return s
}

// openRouterCache sends prompt_cache_key only. OpenRouter rejects the GPT-5.6
// prompt_cache_options payload, and breakpoints are part of that same policy.
type openRouterCache struct{ key string }

func (c openRouterCache) apply(req *responsesRequest) { req.PromptCacheKey = c.key }
func (openRouterCache) headers(http.Header)           {}
func (openRouterCache) breakpoints() bool             { return false }

// Model media capability is prefix match against the selected model id.
// Unknown models accept text only (a safe default).

// Prefixes that imply vision / image input on OpenAI-compatible stacks.
var visionModelPrefixes = []string{
	"gpt-4o",
	"gpt-4.1",
	"gpt-4-turbo",
	"gpt-4-vision",
	"gpt-5",
	"o1",
	"o3",
	"o4",
	"computer-use",
}

// Model prefixes that accept PDF / document file input (Responses input_file).
var pdfModelPrefixes = []string{
	"gpt-4o",
	"gpt-4.1",
	"gpt-5",
	"o1",
	"o3",
	"o4",
}

func modelHasPrefix(model string, prefixes []string) bool {
	model = strings.TrimSpace(strings.ToLower(model))
	if model == "" {
		return false
	}
	for _, p := range prefixes {
		if strings.HasPrefix(model, p) {
			return true
		}
	}
	return false
}

// modelSupportsMIME is the OpenAI-strategy capability matrix for a model id.
func modelSupportsMIME(model, mimeType string) bool {
	mime := message.NormalizeMIME(mimeType)
	if message.IsTextMIME(mime) {
		return true
	}
	if strings.HasPrefix(mime, "image/") {
		return modelHasPrefix(model, visionModelPrefixes)
	}
	if mime == "application/pdf" {
		return modelHasPrefix(model, pdfModelPrefixes)
	}
	return false
}
