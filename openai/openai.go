package openai

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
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
	// keyOnlyCache sends prompt_cache_key alone: OpenRouter rejects the
	// GPT-5.6 cache options.
	keyOnlyCache bool
	// providerOnly pins routing to these provider slugs with fallbacks off.
	// Empty leaves provider choice to the endpoint.
	providerOnly []string
}

// promptCache is a request's cache profile for the model and endpoint.
// Every profile sends key as prompt_cache_key. xAI also reads it as
// x-grok-conv-id and rejects the GPT-5.6 fields; GPT-5.6+ gets its cache
// options and content-block breakpoints.
type promptCache struct {
	key         string
	grokHeader  bool
	breakpoints bool
}

func (s *Model) promptCache(key string) promptCache {
	grok := strings.Contains(strings.ToLower(s.baseURL), "x.ai") || strings.HasPrefix(strings.ToLower(s.model), "grok")
	return promptCache{key: strings.TrimSpace(key), grokHeader: grok && !s.keyOnlyCache, breakpoints: !grok && !s.keyOnlyCache}
}

// New is a model client over client, whose requests carry their trace
// context (W3C traceparent), so a gateway before the provider continues
// the turn's trace. A nil client is http.DefaultClient's settings.
func New(client *http.Client) *Model {
	return &Model{httpClient: provider.NewClient(client), baseURL: "https://api.openai.com/v1"}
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
	return telemetry.ModelIdentity{Provider: telemetry.GenAIProviderOpenAI, Model: s.model}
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

// MaxContextWindow is the window of the first of contextWindows whose
// prefix the model id has.
func (s *Model) MaxContextWindow() (int, error) {
	for _, w := range contextWindows {
		if strings.HasPrefix(s.model, w.prefix) {
			return w.tokens, nil
		}
	}
	return 0, provider.UnknownModel(s.model)
}

// CountTokens counts req's input tokens with /responses/input_tokens. A
// provider without the endpoint (Azure OpenAI, local servers) fails with
// tacklr.ErrCannotCount.
func (s *Model) CountTokens(ctx context.Context, req tacklr.ModelRequest) (int, error) {
	if err := provider.Ready(s.apiKey, s.model); err != nil {
		return 0, err
	}
	input, tools := requestInput(req, s.promptCache(req.CacheKey))
	return provider.Count(ctx, s.post("/responses/input_tokens", countTokensRequest{Model: s.model, Input: input, Tools: tools}))
}

// Invoke streams one response to req.
func (s *Model) Invoke(ctx context.Context, req tacklr.ModelRequest) chan tacklr.LLMResponseChunk {
	chunks := provider.NewChunks(ctx)
	if err := provider.Ready(s.apiKey, s.model); err != nil {
		chunks.Fail(err)
		close(chunks.C)
		return chunks.C
	}
	cache := s.promptCache(req.CacheKey)
	input, tools := requestInput(req, cache)
	body := responsesRequest{
		Model:          s.model,
		Input:          input,
		Tools:          tools,
		Stream:         true,
		Include:        []string{"reasoning.encrypted_content"},
		PromptCacheKey: cache.key,
	}
	if cache.breakpoints {
		body.PromptCache = &promptCacheOptions{Mode: "implicit", TTL: "30m"}
	}
	if len(s.providerOnly) > 0 {
		body.Provider = &providerPreferences{Only: s.providerOnly}
	}
	if req.ToolChoiceNone {
		body.ToolChoice = "none"
	}
	if s.reasoning != "" || s.reasoningSummary != "" {
		body.Reasoning = &reasoningDetail{Effort: s.reasoning, Summary: s.reasoningSummary}
	}
	r := &reader{chunks: chunks}
	post := s.post("/responses", body)
	if cache.grokHeader && cache.key != "" {
		post.Header.Set("x-grok-conv-id", cache.key)
	}
	provider.Stream(ctx, chunks, post, r.handle)
	return chunks.C
}

// post is body sent to path of the provider, authorized with the API key.
func (s *Model) post(path string, body any) provider.Request {
	raw, _ := json.Marshal(body)
	return provider.Request{
		Client:   s.httpClient,
		URL:      strings.TrimRight(s.baseURL, "/") + path,
		Header:   http.Header{"Authorization": {"Bearer " + s.apiKey}},
		Body:     raw,
		Classify: classifyProviderFailure,
	}
}

// requestInput is req's Responses input items as one JSON array, and its
// tools as JSON (nil when it has none). Each item is an input type of
// this package, so both always encode.
func requestInput(req tacklr.ModelRequest, cache promptCache) (input, tools json.RawMessage) {
	input, _ = json.Marshal(inputItems(req.Messages, req.SystemPrompt, cache.breakpoints))
	if len(req.Tools) > 0 {
		tools, _ = json.Marshal(functionTools(req.Tools))
	}
	return input, tools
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
			usage.Usage = telemetry.TokenUsage{Input: u.InputTokens, Output: u.OutputTokens, Reasoning: u.ReasoningTokens}
			if d := u.OutputTokensDetails; d != nil && d.ReasoningTokens > 0 {
				usage.Usage.Reasoning = d.ReasoningTokens
			}
			if d := u.InputTokensDetails; d != nil {
				usage.Usage.Cached, usage.Usage.CacheWrite = d.CachedTokens, d.CacheWriteTokens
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
	failed := &provider.APIStatusError{Status: http.StatusOK}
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
	namespace, name := message.SplitQualified(fc.Name)
	r.chunks.Send(tacklr.LLMResponseChunk{
		Type: session.EventFunctionCall,
		ToolCalls: []message.ToolCall{{
			ID:        fc.CallID,
			Type:      "function_call",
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

// inputItems are the Responses input items of messages after the system
// prompt. With breakpoints, the system prompt, the plan and the last tool
// output are cache breakpoints.
func inputItems(messages []*message.Message, systemPrompt string, breakpoints bool) []any {
	// Responses API requires each function_call to be immediately followed by its
	// function_call_output (same call_id). Parallel tool batches must interleave
	// call→output, not emit all calls then all outputs.
	paired := make(map[*message.Message]bool)
	var items []any
	var lastToolOut *functionCallOutputRequest
	cached := func(text string) []any {
		return []any{inputTextPart{Type: "input_text", Text: text, PromptCacheBreakpoint: &promptCacheBreakpoint{Mode: "explicit"}}}
	}

	if text := strings.TrimSpace(systemPrompt); text != "" {
		if breakpoints {
			items = append(items, multiInputRequest{Role: string(message.RoleDeveloper), Content: cached(text)})
		} else {
			items = append(items, easyInputRequest{Role: string(message.RoleDeveloper), Content: text})
		}
	}

	appendFunctionCall := func(tc message.ToolCall) {
		callID := tc.ID
		args := tc.Arguments
		if args == "" {
			args = "{}"
		}
		status := string(message.StatusCompleted)
		if tc.Status == string(message.StatusInProgress) || tc.Status == string(message.StatusIncomplete) {
			status = tc.Status
		}
		items = append(items, functionCallInputRequest{
			Type:      "function_call",
			CallID:    callID,
			Name:      message.QualifiedName(tc.Namespace, tc.Name),
			Arguments: args,
			Status:    status,
		})
		i := slices.IndexFunc(messages, func(m *message.Message) bool {
			return m != nil && m.Role == message.RoleTool && !paired[m] && m.ToolCallID == callID
		})
		if i >= 0 {
			out := messages[i]
			paired[out] = true
			lastToolOut = &functionCallOutputRequest{
				Type:   "function_call_output",
				CallID: callID,
				Output: out.Content,
				Status: string(message.StatusCompleted),
			}
			items = append(items, lastToolOut)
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
			items = append(items, marshalRoleContent(string(msg.Role), msg))

		case message.RoleDeveloper:
			if breakpoints && tacklr.IsPlanDocument(msg) {
				items = append(items, multiInputRequest{Role: string(message.RoleDeveloper), Content: cached(msg.Content)})
			} else {
				items = append(items, marshalRoleContent(string(message.RoleDeveloper), msg))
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
			items = append(items, item)

		case message.RoleAssistant:
			if msg.Content != "" || len(msg.ContentParts) > 0 {
				items = append(items, marshalRoleContent(string(msg.Role), msg))
			}
			for _, tc := range msg.ToolCalls {
				appendFunctionCall(tc)
			}
		}
	}

	if breakpoints && lastToolOut != nil {
		text, _ := lastToolOut.Output.(string)
		lastToolOut.Output = cached(text)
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
	s.keyOnlyCache = true
	return s
}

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
