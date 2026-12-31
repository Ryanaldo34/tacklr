// Package anthropic is the model.Model for Claude models on the Claude API
// (the Messages API). It streams each request, replays thinking blocks
// unchanged, counts tokens with the API's count endpoint, and caches the
// stable prefix of each request.
package anthropic

import (
	"cmp"
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/engine/internal/model"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
)

const (
	defaultBaseURL = "https://api.anthropic.com/v1"
	// apiVersion is the anthropic-version every request sends.
	apiVersion = "2026-10-21"
	// defaultMaxTokens bounds a response when the host sets no limit. The
	// request streams, so a large limit does not time out.
	defaultMaxTokens = 64000
)

// Config is a Model's endpoint and settings.
type Config struct {
	// URL is the API's base URL: a gateway in front of the Claude API, or
	// another Messages API, such as Microsoft Foundry's
	// https://<resource>.services.ai.azure.com/anthropic/v1. Empty is
	// https://api.anthropic.com/v1.
	URL string
	// APIKey is sent as x-api-key.
	APIKey string
	// Model is the model id, such as claude-opus-5-5.
	Model string
	// Effort is output_config.effort: low, medium, high, xhigh or max.
	// Empty sends none, so the model's default applies.
	Effort string
	// MaxTokens is max_tokens, the limit on each response. Zero is
	// 64,000.
	MaxTokens int
}

// Model holds only model and endpoint settings. Each request carries its
// own prompt, so one Model is safe to share across sessions.
type Model struct {
	httpClient *http.Client
	cfg        Config
}

// New is a client of cfg's endpoint over client, whose requests carry
// their trace context (W3C traceparent). A nil client is
// http.DefaultClient's settings.
func New(client *http.Client, cfg Config) *Model {
	cfg.URL = cmp.Or(cfg.URL, defaultBaseURL)
	return &Model{httpClient: model.HTTPClient(client), cfg: cfg}
}

// Identity names the provider and the model id.
func (m *Model) Identity() model.Identity {
	return model.Identity{Provider: telemetry.GenAIProviderAnthropic, Model: m.cfg.Model}
}

// MaxContextWindow is the known window of the model id.
func (m *Model) MaxContextWindow() (int, error) {
	if !isClaude(m.cfg.Model) {
		return 0, model.UnknownModel(m.cfg.Model)
	}
	if hasPrefix(m.cfg.Model, smallWindowModels) {
		return 200_000, nil
	}
	return 1_000_000, nil
}

// SupportsMIME reports the binary input types every Claude model accepts:
// JPEG, PNG, GIF and WebP images, and PDF documents. Any model id works,
// such as a Foundry deployment name: a Messages API serves Claude models.
func (m *Model) SupportsMIME(mimeType string) bool {
	switch mimeType {
	case "image/jpeg", "image/png", "image/gif", "image/webp", "application/pdf":
		return true
	}
	return false
}

// CountTokens counts req's input tokens with the count endpoint. A gateway
// without the endpoint fails with model.ErrCannotCount.
func (m *Model) CountTokens(ctx context.Context, req model.Request) (int, error) {
	return model.Count(ctx, m.post("/messages/count_tokens", m.request(req).counted()))
}

// Invoke streams one response to req.
func (m *Model) Invoke(ctx context.Context, req model.Request, emit func(model.Delta)) (model.Reply, error) {
	s := &stream{emit: emit, blocks: map[int]*block{}}
	err := model.Stream(ctx, m.post("/messages", m.request(req)), s.handle)
	return s.reply, err
}

// post is body sent to path of the API.
func (m *Model) post(path string, body any) model.Post {
	return model.Post{
		Client:   m.httpClient,
		URL:      strings.TrimRight(m.cfg.URL, "/") + path,
		Header:   http.Header{"X-Api-Key": {m.cfg.APIKey}, "Anthropic-Version": {apiVersion}},
		Body:     encode(body),
		Classify: classifyStatus,
	}
}

// request is req on the wire, with this model's settings: adaptive
// thinking, summarized so the reasoning streams as text, on a model that
// has it.
func (m *Model) request(req model.Request) request {
	r := request{
		Model:        m.cfg.Model,
		MaxTokens:    m.cfg.MaxTokens,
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
	if !hasPrefix(m.cfg.Model, noAdaptiveThinkingModels) {
		r.Thinking = &thinking{Type: "adaptive", Display: "summarized"}
	}
	if m.cfg.Effort != "" {
		r.OutputConfig = &outputConfig{Effort: m.cfg.Effort}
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
