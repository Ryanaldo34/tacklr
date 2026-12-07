// Package anthropic is the model.Model for Claude models on the Claude API
// (the Messages API). It streams each request, replays thinking blocks
// unchanged, counts tokens with the API's count endpoint, and caches the
// stable prefix of each request.
package anthropic

import (
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/provider"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/telemetry"
)

const (
	defaultBaseURL = "https://api.anthropic.com/v1"
	// apiVersion is the anthropic-version every request sends.
	apiVersion = "2026-10-21"
	// defaultMaxTokens bounds a response when the host sets no limit. The
	// request streams, so a large limit does not time out.
	defaultMaxTokens = 64000
)

// Model holds only model and endpoint settings. Each request carries its
// own prompt, so one Model is safe to share across sessions.
type Model struct {
	httpClient    *http.Client
	baseURL       string
	apiKey        string
	model         string
	effort        string
	maxTokens     int
	contextWindow int
}

// New is a client over client, whose requests carry their trace context
// (W3C traceparent). A nil client is http.DefaultClient's settings.
func New(client *http.Client) *Model {
	return &Model{httpClient: provider.NewClient(client), baseURL: defaultBaseURL}
}

// WithAPIKey sets the API key, sent as x-api-key.
func (m *Model) WithAPIKey(key string) *Model {
	m.apiKey = key
	return m
}

// WithModel sets the model id, such as claude-opus-5-5.
func (m *Model) WithModel(model string) *Model {
	m.model = model
	return m
}

// WithURL sets the API's base URL: a gateway in front of the Claude API,
// or another Messages API, such as Microsoft Foundry's
// https://<resource>.services.ai.azure.com/anthropic/v1. The default is
// https://api.anthropic.com/v1.
func (m *Model) WithURL(url string) *Model {
	m.baseURL = url
	return m
}

// WithEffort sets output_config.effort: low, medium, high, xhigh or max.
// Empty sends none, so the model's default applies. Defaults differ by
// model: claude-opus-5-5 defaults to medium.
func (m *Model) WithEffort(effort string) *Model {
	m.effort = effort
	return m
}

// WithMaxTokens sets max_tokens, the limit on each response. The default
// is 64,000.
func (m *Model) WithMaxTokens(n int) *Model {
	m.maxTokens = n
	return m
}

// WithContextWindow sets the model's context window in tokens, for a model
// id the client does not know, such as a Foundry deployment name.
func (m *Model) WithContextWindow(n int) *Model {
	m.contextWindow = n
	return m
}

// Identity names the provider and the model id.
func (m *Model) Identity() model.Identity {
	return model.Identity{Provider: telemetry.GenAIProviderAnthropic, Model: m.model}
}

// MaxContextWindow is the window WithContextWindow set, else the known
// window of the model id.
func (m *Model) MaxContextWindow() (int, error) {
	if m.contextWindow > 0 {
		return m.contextWindow, nil
	}
	if !isClaude(m.model) {
		return 0, provider.UnknownModel(m.model)
	}
	if hasPrefix(m.model, smallWindowModels) {
		return 200_000, nil
	}
	return 1_000_000, nil
}

// SupportsMIME reports the input types every Claude model accepts: text,
// JPEG, PNG, GIF and WebP images, and PDF documents. Any model id works,
// such as a Foundry deployment name: a Messages API serves Claude models.
func (m *Model) SupportsMIME(mimeType string) bool {
	switch mime := message.NormalizeMIME(mimeType); mime {
	case "image/jpeg", "image/png", "image/gif", "image/webp", "application/pdf":
		return true
	default:
		return message.IsTextMIME(mime)
	}
}

// CountTokens counts req's input tokens with the count endpoint. A gateway
// without the endpoint fails with model.ErrCannotCount.
func (m *Model) CountTokens(ctx context.Context, req model.Request) (int, error) {
	if err := provider.Ready(m.apiKey, m.model); err != nil {
		return 0, err
	}
	return provider.Count(ctx, m.post("/messages/count_tokens", m.request(req).counted()))
}

// Invoke streams one response to req.
func (m *Model) Invoke(ctx context.Context, req model.Request, emit func(model.Delta)) (model.Reply, error) {
	if err := provider.Ready(m.apiKey, m.model); err != nil {
		return model.Reply{}, err
	}
	s := &stream{emit: emit, blocks: map[int]*block{}}
	err := provider.Stream(ctx, m.post("/messages", m.request(req)), s.handle)
	return s.reply, err
}

// post is body sent to path of the API.
func (m *Model) post(path string, body any) provider.Request {
	return provider.Request{
		Client:   m.httpClient,
		URL:      strings.TrimRight(m.baseURL, "/") + path,
		Header:   http.Header{"X-Api-Key": {m.apiKey}, "Anthropic-Version": {apiVersion}},
		Body:     encode(body),
		Classify: classifyStatus,
	}
}

// request is req on the wire, with this model's settings: adaptive
// thinking, summarized so the reasoning streams as text, on a model that
// has it.
func (m *Model) request(req model.Request) request {
	r := request{
		Model:        m.model,
		MaxTokens:    m.maxTokens,
		Stream:       true,
		System:       systemBlocks(req.SystemPrompt),
		Tools:        toolDefinitions(req.Tools),
		Messages:     turns(req.Messages, req.CachePrefix),
		CacheControl: &ephemeral,
	}
	if r.MaxTokens <= 0 {
		r.MaxTokens = defaultMaxTokens
	}
	if req.ToolChoiceNone && len(r.Tools) > 0 {
		r.ToolChoice = &toolChoice{Type: "none"}
	}
	if !hasPrefix(m.model, noAdaptiveThinkingModels) {
		r.Thinking = &thinking{Type: "adaptive", Display: "summarized"}
	}
	if m.effort != "" {
		r.OutputConfig = &outputConfig{Effort: m.effort}
	}
	return r
}

// smallWindowModels have a 200K-token context window. Later models have
// 1M.
var smallWindowModels = []string{"claude-3", "claude-haiku-4-5", "claude-sonnet-4-5", "claude-opus-4-5", "claude-opus-4-1", "claude-opus-4-0", "claude-sonnet-4-0", "claude-opus-4-2", "claude-sonnet-4-2"}

// noAdaptiveThinkingModels predate adaptive thinking. Requests to them
// send no thinking configuration.
var noAdaptiveThinkingModels = []string{"claude-3", "claude-haiku-4-5", "claude-sonnet-4-5", "claude-opus-4-5", "claude-opus-4-1", "claude-opus-4-0", "claude-sonnet-4-0", "claude-opus-4-2", "claude-sonnet-4-2"}

// modelName is the model id after a gateway's prefix (vendor/model).
func modelName(model string) string {
	return strings.ToLower(model[strings.LastIndex(model, "/")+1:])
}

func isClaude(model string) bool {
	return strings.HasPrefix(modelName(model), "claude-")
}

func hasPrefix(model string, prefixes []string) bool {
	name := modelName(model)
	return slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(name, p) })
}
