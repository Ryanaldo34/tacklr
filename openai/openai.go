package openai

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/message"

	"github.com/ryanaldo34/tacklr/internal/provider"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/openai/internal/wire"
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

func (s *Model) WithAPIKey(key string) *Model {
	s.apiKey = key
	return s
}

func (s *Model) WithModel(model string) *Model {
	s.model = model
	return s
}

// Identity names the provider and the model id.
func (s *Model) Identity() model.Identity {
	return model.Identity{Provider: telemetry.GenAIProviderOpenAI, Model: s.model}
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

// WithReasoningLevel sets the reasoning effort ("low", "medium", "high").
// A level with no summary set asks for the "auto" summary, so the
// reasoning streams as reasoning deltas.
func (s *Model) WithReasoningLevel(level string) *Model {
	s.reasoning = level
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

// SupportsMIME implements model.Model for the selected model id.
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
// model.ErrCannotCount.
func (s *Model) CountTokens(ctx context.Context, req model.Request) (int, error) {
	if err := provider.Ready(s.apiKey, s.model); err != nil {
		return 0, err
	}
	cache := s.promptCache(req.CacheKey)
	return provider.Count(ctx, s.post("/responses/input_tokens", wire.CountRequest{Model: s.model, Input: inputItems(req.Messages, req.CachePrefix, req.SystemPrompt, cache.breakpoints), Tools: functionTools(req.Tools)}))
}

// Invoke streams one response to req.
func (s *Model) Invoke(ctx context.Context, req model.Request, emit func(model.Delta)) (model.Reply, error) {
	if err := provider.Ready(s.apiKey, s.model); err != nil {
		return model.Reply{}, err
	}
	cache := s.promptCache(req.CacheKey)
	body := wire.Request{
		Model:          s.model,
		Input:          inputItems(req.Messages, req.CachePrefix, req.SystemPrompt, cache.breakpoints),
		Tools:          functionTools(req.Tools),
		Stream:         true,
		Include:        []string{"reasoning.encrypted_content"},
		PromptCacheKey: cache.key,
	}
	if cache.breakpoints {
		body.PromptCache = &wire.PromptCache{Mode: "implicit", TTL: "30m"}
	}
	if len(s.providerOnly) > 0 {
		body.Provider = &wire.ProviderOnly{Only: s.providerOnly}
	}
	if req.ToolChoiceNone {
		body.ToolChoice = "none"
	}
	if s.reasoning != "" || s.reasoningSummary != "" {
		body.Reasoning = &wire.Reasoning{Effort: s.reasoning, Summary: s.reasoningSummary}
	}
	r := &reader{emit: emit}
	post := s.post("/responses", body)
	if cache.grokHeader && cache.key != "" {
		post.Header.Set("x-grok-conv-id", cache.key)
	}
	err := provider.Stream(ctx, post, r.handle)
	return r.reply, err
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

// reader turns a Responses API event stream into a reply, emitting its
// text deltas. Text in output_text is always message text: DeepSeek on
// Foundry streams its thinking there, in <think> tags, which clients
// already handle.
type reader struct {
	emit  func(model.Delta)
	reply model.Reply
	item  string
}

// handle applies one event. It is true when the stream ended, and its
// error is the stream's failure.
func (r *reader) handle(ev wire.Event) (bool, error) {
	id := cmp.Or(ev.ItemID, r.item)
	switch ev.Type {
	case "response.output_item.added":
		var item wire.OutputMessage
		if json.Unmarshal(ev.Item, &item) == nil {
			r.item = item.ID
		}
	case "response.output_text.delta":
		r.delta(model.DeltaText, id, ev.Delta)
	case "response.reasoning_text.delta", "response.reasoning_summary_text.delta":
		r.delta(model.DeltaReasoning, id, ev.Delta)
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
		if u := ev.Response.Usage; u != nil {
			usage := &r.reply.Usage
			*usage = model.Usage{Input: u.InputTokens, Output: u.OutputTokens, Reasoning: u.ReasoningTokens}
			if d := u.OutputTokensDetails; d != nil && d.ReasoningTokens > 0 {
				usage.Reasoning = d.ReasoningTokens
			}
			if d := u.InputTokensDetails; d != nil {
				usage.Cached, usage.CacheWrite = d.CachedTokens, d.CacheWriteTokens
			}
		}
		return true, nil
	}
	return false, nil
}

func (r *reader) delta(kind model.DeltaKind, id, text string) {
	if text != "" {
		r.emit(model.Delta{Kind: kind, MessageID: id, Content: text})
	}
}

// terminalError is the error of an event that ended the response without
// a usable answer: a stop-reason sentinel when its reason is known, else
// the provider's error.
func terminalError(ev wire.Event) error {
	detail := cmp.Or(ev.Response.IncompleteDetails, ev.IncompleteDetails, &wire.IncompleteDetail{})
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

// complete adds a finished output item to the reply. A message that only
// refuses is the stream's error.
func (r *reader) complete(raw json.RawMessage) error {
	var kind struct {
		Type string `json:"type"`
	}
	_ = json.Unmarshal(raw, &kind)
	switch kind.Type {
	case "message":
		var msg wire.OutputMessage
		_ = json.Unmarshal(raw, &msg)
		var text strings.Builder
		refused, reason := false, ""
		for _, c := range msg.Content {
			switch c.Type {
			case "output_text":
				text.WriteString(c.Text)
			case "refusal":
				refused, reason = true, cmp.Or(reason, c.Refusal)
			}
		}
		if refused && strings.TrimSpace(text.String()) == "" {
			return fmt.Errorf("%w: %s", model.ErrModelRefused, cmp.Or(reason, "model refused"))
		}
		r.reply.Messages = append(r.reply.Messages, &message.Message{Role: message.RoleAssistant, MessageID: msg.ID, Content: text.String()})
	case "function_call":
		var fc wire.FunctionCall
		if json.Unmarshal(raw, &fc) == nil && fc.Status == "completed" {
			namespace, name := message.SplitQualified(fc.Name)
			r.reply.Messages = append(r.reply.Messages, &message.Message{Role: message.RoleAssistant, ToolCalls: []message.ToolCall{{ID: fc.CallID, Name: name, Namespace: namespace, Arguments: fc.Arguments}}})
		}
	case "reasoning":
		var item wire.ReasoningItem
		_ = json.Unmarshal(raw, &item)
		var text strings.Builder
		for _, p := range item.Summary {
			if p.Type == "" || p.Type == "summary_text" {
				text.WriteString(p.Text)
			}
		}
		if text.Len() == 0 {
			for _, p := range item.Content {
				if p.Type == "" || p.Type == "reasoning_text" {
					text.WriteString(p.Text)
				}
			}
		}
		r.reply.Messages = append(r.reply.Messages, &message.Message{Role: message.RoleReasoning, MessageID: item.ID, Content: text.String(), EncryptedContent: item.EncryptedContent})
	}
	return nil
}

// inputItems are the Responses input items of messages after the system
// prompt. With breakpoints, the system prompt, the developer message that
// ends the cacheable prefix (messages[prefix-1], the plan document) and the
// last tool output are cache breakpoints. Each call is followed at once by
// its output, which the API requires; an output of no call is dropped.
func inputItems(messages []*message.Message, prefix int, systemPrompt string, breakpoints bool) []any {
	paired := map[*message.Message]bool{}
	var items []any
	var lastOutput *wire.FunctionCallOutput
	cached := func(text string) []any {
		return []any{wire.InputText{Type: "input_text", Text: text, Breakpoint: &wire.Breakpoint{Mode: "explicit"}}}
	}
	if text := strings.TrimSpace(systemPrompt); text != "" {
		if breakpoints {
			items = append(items, wire.PartsMessage{Role: string(message.RoleDeveloper), Content: cached(text)})
		} else {
			items = append(items, wire.TextMessage{Role: string(message.RoleDeveloper), Content: text})
		}
	}
	for i, msg := range messages {
		if msg == nil {
			continue
		}
		switch msg.Role {
		case message.RoleUser, message.RoleSystem:
			items = append(items, roleContent(msg))
		case message.RoleDeveloper:
			if breakpoints && i == prefix-1 {
				items = append(items, wire.PartsMessage{Role: string(message.RoleDeveloper), Content: cached(msg.Content)})
			} else {
				items = append(items, roleContent(msg))
			}
		case message.RoleReasoning:
			item := wire.ReasoningItem{Type: "reasoning", Summary: []wire.SummaryPart{}}
			if enc := strings.TrimSpace(msg.EncryptedContent); enc != "" {
				item.ID, item.EncryptedContent = msg.MessageID, enc
			}
			if text := strings.TrimSpace(msg.Content); text != "" {
				item.Summary = []wire.SummaryPart{{Type: "summary_text", Text: text}}
			}
			items = append(items, item)
		case message.RoleAssistant:
			if msg.Content != "" || len(msg.ContentParts) > 0 {
				items = append(items, roleContent(msg))
			}
			for _, tc := range msg.ToolCalls {
				items = append(items, wire.FunctionCall{Type: "function_call", CallID: tc.ID, Name: message.QualifiedName(tc.Namespace, tc.Name), Arguments: cmp.Or(tc.Arguments, "{}"), Status: "completed"})
				j := slices.IndexFunc(messages, func(m *message.Message) bool {
					return m != nil && m.Role == message.RoleTool && !paired[m] && m.ToolCallID == tc.ID
				})
				if j < 0 {
					continue
				}
				paired[messages[j]] = true
				lastOutput = &wire.FunctionCallOutput{Type: "function_call_output", CallID: tc.ID, Output: messages[j].Content, Status: "completed"}
				items = append(items, lastOutput)
			}
		}
	}
	if breakpoints && lastOutput != nil {
		text, _ := lastOutput.Output.(string)
		lastOutput.Output = cached(text)
	}
	return items
}

// roleContent is msg as a message item: text content without parts,
// else the parts (input_text, input_image, input_file).
func roleContent(msg *message.Message) any {
	role := string(msg.Role)
	var parts []any
	if t := strings.TrimSpace(msg.Content); t != "" && len(msg.ContentParts) > 0 {
		parts = append(parts, wire.InputText{Type: "input_text", Text: t})
	}
	for _, p := range msg.ContentParts {
		switch {
		case p.Type == message.ContentTypeInputImage && p.ImageURL != nil && p.ImageURL.URL != "":
			parts = append(parts, wire.InputImage{Type: "input_image", ImageURL: p.ImageURL.URL, Detail: p.ImageURL.Detail})
		case p.Type == message.ContentTypeInputFile && p.FileData != nil && p.FileData.Data != "":
			fd := p.FileData
			parts = append(parts, wire.InputFile{Type: "input_file", Filename: cmp.Or(fd.Filename, "document.pdf"), FileData: message.DataURL(fd.MIMEType, fd.Data), FileID: fd.FileID})
		}
	}
	if len(parts) == 0 {
		return wire.TextMessage{Role: role, Content: msg.Content}
	}
	return wire.PartsMessage{Role: role, Content: parts}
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
	return slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(model, p) })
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
