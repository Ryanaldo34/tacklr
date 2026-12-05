package openai_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/testhttp"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// request is what the provider received in the last /responses call.
type request struct {
	body   map[string]any
	header http.Header
}

// provider is a Responses API that answers every request with the SSE
// events, one data line each, and keeps the last request.
func provider(t *testing.T, events ...string) (*httptest.Server, *request) {
	t.Helper()
	var stream strings.Builder
	for _, ev := range events {
		stream.WriteString("data: " + ev + "\n\n")
	}
	got := &request{}
	srv := testhttp.New(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &got.body)
		got.header = r.Header.Clone()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, stream.String())
	}))
	return srv, got
}

// invoke runs one request against srv and returns every chunk of the stream.
func invoke(ctx context.Context, t *testing.T, m *openai.Model, req tacklr.ModelRequest) []tacklr.LLMResponseChunk {
	t.Helper()
	ch := m.Invoke(ctx, req)
	var out []tacklr.LLMResponseChunk
	for c := range ch {
		out = append(out, c)
	}
	return out
}

func hello() tacklr.ModelRequest {
	return tacklr.ModelRequest{Messages: []*message.Message{{Role: message.RoleUser, Content: "hi"}}}
}

const completed = `{"type":"response.completed","response":{"status":"completed"}}`

// TestModel_capabilitiesFollowTheModelID: media support and the context
// window come from the model id; an unknown model takes text only and has
// no known window.
func TestModel_capabilitiesFollowTheModelID(t *testing.T) {
	t.Parallel()
	gpt4o, unknown, unset := openai.New(nil).WithModel("gpt-4o"), openai.New(nil).WithModel("unknown-local-llm"), openai.New(nil)
	mimes := []string{"", "text/markdown", "image/png", "application/pdf", "application/zip"}

	supported := func(m *openai.Model) []bool {
		out := make([]bool, len(mimes))
		for i, mime := range mimes {
			out[i] = m.SupportsMIME(mime)
		}
		return out
	}
	window := func(model string) string {
		n, err := openai.New(nil).WithModel(model).MaxContextWindow()
		return fmt.Sprint(n, " ", errors.Is(err, tacklr.ErrUnknownModel))
	}

	if got := supported(gpt4o); !slices.Equal(got, []bool{true, true, true, true, false}) {
		t.Errorf("gpt-4o supports %v of %v", got, mimes)
	}
	if got := supported(unset); !slices.Equal(got, []bool{true, true, false, false, false}) {
		t.Errorf("no model supports %v of %v", got, mimes)
	}
	if got := tacklr.UnsupportedMIMEs(unknown, []string{"text/plain", "image/png", "image/png", "application/pdf"}); !slices.Equal(got, []string{"image/png", "application/pdf"}) {
		t.Errorf("an unknown model rejects %v, want each binary type once", got)
	}
	for model, want := range map[string]string{"gpt-5.4": "1000000 false", "o3-custom": "200000 false", "gpt-5-preview": "1000000 false", "mystery-model": "0 true"} {
		if got := window(model); got != want {
			t.Errorf("window of %s = %s, want %s", model, got, want)
		}
	}
	if id := gpt4o.ModelTelemetryIdentity(); id != (telemetry.ModelIdentity{Provider: telemetry.GenAIProviderOpenAI, Model: "gpt-4o"}) {
		t.Errorf("identity = %+v, want openai gpt-4o", id)
	}
}

// TestInvoke_requiresAKey: a call or a count without an API key fails
// before it reaches the provider.
func TestInvoke_requiresAKey(t *testing.T) {
	t.Parallel()
	m := openai.New(http.DefaultClient).WithModel("gpt-4o")

	invoked := (<-m.Invoke(t.Context(), hello())).Error
	_, counted := m.CountTokens(t.Context(), hello())

	if !errors.Is(invoked, tacklr.ErrApiKeyNotSet) || !errors.Is(counted, tacklr.ErrApiKeyNotSet) {
		t.Fatalf("invoke = %v, count = %v; want no key set", invoked, counted)
	}
}

func TestCountTokens_sendsTheInputToTheCountEndpoint(t *testing.T) {
	t.Parallel()
	var path string
	var body map[string]any
	srv := testhttp.New(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		path = r.URL.Path
		_ = json.Unmarshal(raw, &body)
		_, _ = io.WriteString(w, `{"input_tokens":42}`)
	}))
	m := openai.New(srv.Client()).WithApiKey("k").WithModel("gpt-4o").WithURL(srv.URL)

	n, err := m.CountTokens(t.Context(), hello())

	if input, _ := body["input"].([]any); err != nil || n != 42 || path != "/responses/input_tokens" || body["model"] != "gpt-4o" || len(input) != 1 {
		t.Errorf("count = %d %v; sent %s %v, want the model and its input", n, err, path, body)
	}
}

// TestInvoke_sendsEachProvidersPromptCacheProfile: the request carries the
// cache key each provider reads, GPT-5.6 also gets its cache options and
// breakpoints, and the stream reports the cached tokens.
func TestInvoke_sendsEachProvidersPromptCacheProfile(t *testing.T) {
	t.Parallel()
	plan := &message.Message{Role: message.RoleDeveloper, Content: "PROJECT PLAN\n────────────\nDo the work"}
	echo := tacklr.NewTool(tacklr.ToolConfig{Name: "echo", Handler: func(context.Context) (string, error) { return "ok", nil }})
	type want struct {
		header      string
		options     any
		breakpoints int
		toolChoice  any
		reasoning   any
		cached      [2]int
	}
	for name, tc := range map[string]struct {
		model func(*http.Client) *openai.Model
		ctx   context.Context
		req   tacklr.ModelRequest
		usage string
		want  want
	}{
		"xAI": {
			model: func(c *http.Client) *openai.Model { return openai.New(c).WithModel("grok-4.6") },
			ctx:   t.Context(),
			req:   tacklr.ModelRequest{Messages: []*message.Message{{Role: message.RoleUser, Content: "ask"}, plan}, SystemPrompt: "stable system", CacheKey: "sess-1"},
			usage: `{"input_tokens":10,"output_tokens":1,"input_tokens_details":{"cached_tokens":8}}`,
			want:  want{header: "sess-1", cached: [2]int{8, 0}},
		},
		"GPT-5.6": {
			model: func(c *http.Client) *openai.Model {
				return openai.New(c).WithModel("gpt-5.6").WithReasoningLevel("high")
			},
			ctx: t.Context(),
			req: tacklr.ModelRequest{ToolChoiceNone: true, Messages: []*message.Message{
				{Role: message.RoleUser, Content: "ask"}, plan,
				{Role: message.RoleAssistant, ToolCalls: []message.ToolCall{{ID: "call_1", Name: "echo", Arguments: "{}"}}},
				{Role: message.RoleTool, ToolCallID: "call_1", Content: "tool-out"},
			}, Tools: []*tacklr.Tool{echo}, SystemPrompt: "stable system", CacheKey: " sess-1 "},
			usage: `{"input_tokens":20,"output_tokens":2,"input_tokens_details":{"cached_tokens":12,"cache_write_tokens":8}}`,
			want: want{
				options: map[string]any{"mode": "implicit", "ttl": "30m"}, breakpoints: 3, toolChoice: "none",
				reasoning: map[string]any{"effort": "high", "summary": "auto"}, cached: [2]int{12, 8},
			},
		},
		// The strategy decides the profile, not a model id that names GPT-5.6.
		"OpenRouter": {
			model: func(c *http.Client) *openai.Model {
				return openai.NewOpenRouter(c).WithModel("openai/gpt-5.6").WithReasoningSummary("concise")
			},
			ctx:   t.Context(),
			req:   tacklr.ModelRequest{Messages: []*message.Message{{Role: message.RoleUser, Content: "ask"}, plan}, SystemPrompt: "stable system", CacheKey: "sess-1"},
			usage: `{"input_tokens":5,"output_tokens":1}`,
			want:  want{reasoning: map[string]any{"summary": "concise"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv, sent := provider(t, `{"type":"response.completed","response":{"status":"completed","usage":`+tc.usage+`}}`, "[DONE]")
			m := tc.model(srv.Client()).WithApiKey("k").WithURL(srv.URL)

			chunks := invoke(tc.ctx, t, m, tc.req)

			input, _ := json.Marshal(sent.body["input"])
			got := want{
				header:      sent.header.Get("x-grok-conv-id"),
				options:     sent.body["prompt_cache_options"],
				breakpoints: strings.Count(string(input), `"prompt_cache_breakpoint"`),
				toolChoice:  sent.body["tool_choice"],
				reasoning:   sent.body["reasoning"],
				cached:      [2]int{chunks[0].Usage.Cached, chunks[0].Usage.CacheWrite},
			}
			if sent.body["prompt_cache_key"] != "sess-1" || fmt.Sprint(got) != fmt.Sprint(tc.want) || len(chunks) != 1 || chunks[0].Type != session.EventComplete {
				t.Errorf("key %v, request and usage = %+v, want %+v; chunks %+v", sent.body["prompt_cache_key"], got, tc.want, chunks)
			}
		})
	}
}

// TestInvoke_pinsProviderOnly: WithProviderOnly sends OpenRouter's provider
// routing block restricted to the given slug with fallbacks disabled.
func TestInvoke_pinsProviderOnly(t *testing.T) {
	t.Parallel()
	srv, sent := provider(t, `{"type":"response.completed","response":{"status":"completed"}}`, "[DONE]")
	m := openai.NewOpenRouter(srv.Client()).
		WithModel("deepseek/deepseek-v4.1-flash").
		WithProviderOnly("particle-ai/us/flex").
		WithApiKey("k").
		WithURL(srv.URL)

	invoke(t.Context(), t, m, tacklr.ModelRequest{Messages: []*message.Message{{Role: message.RoleUser, Content: "ask"}}})

	prov, _ := sent.body["provider"].(map[string]any)
	only, _ := prov["only"].([]any)
	if prov == nil || len(only) != 1 || only[0] != "particle-ai/us/flex" || prov["allow_fallbacks"] != false {
		t.Fatalf("provider routing = %v, want only [particle-ai/us/flex] with fallbacks disabled", sent.body["provider"])
	}
}

// inputOf is the input items of the request the provider got.
func inputOf(sent *request) []map[string]any {
	var out []map[string]any
	for _, item := range sent.body["input"].([]any) {
		out = append(out, item.(map[string]any))
	}
	return out
}

// same reports whether got, decoded from JSON, is the JSON want.
func same(got any, want string) bool {
	var w any
	_ = json.Unmarshal([]byte(want), &w)
	return reflect.DeepEqual(got, w)
}

func TestInvoke_sendsEachCallFollowedByItsOutput(t *testing.T) {
	t.Parallel()
	srv, sent := provider(t, completed, "[DONE]")
	m := openai.New(srv.Client()).WithApiKey("k").WithModel("m").WithURL(srv.URL)

	invoke(t.Context(), t, m, tacklr.ModelRequest{Messages: []*message.Message{
		nil,
		{Role: message.RoleAssistant, Content: "checking", ToolCalls: []message.ToolCall{
			{ID: "call_1", Name: "greet", Namespace: "ado"},
			{ID: "call_2", Name: "greet", Arguments: `{"a":1}`, Status: string(message.StatusIncomplete)},
			{ID: "call_3", Name: "greet"},
		}},
		{Role: message.RoleTool, ToolCallID: "call_1", Content: "ok"},
		{Role: message.RoleTool, ToolCallID: "call_2", Content: "ok2"},
		{Role: message.RoleTool, ToolCallID: "call_ghost", Content: "nope"},
	}})

	var got []string
	for _, item := range inputOf(sent) {
		got = append(got, fmt.Sprint(item["type"], " ", item["call_id"], " ", item["name"], " ", item["arguments"], " ", item["status"]))
	}
	want := []string{
		"<nil> <nil> <nil> <nil> <nil>",
		"function_call call_1 ado__greet {} completed",
		"function_call_output call_1 <nil> <nil> completed",
		`function_call call_2 greet {"a":1} incomplete`,
		"function_call_output call_2 <nil> <nil> completed",
		"function_call call_3 greet {} completed",
	}
	if !slices.Equal(got, want) {
		t.Errorf("input =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestInvoke_marksTheLastToolOutputAsACacheBreakpoint(t *testing.T) {
	t.Parallel()
	srv, sent := provider(t, completed, "[DONE]")
	m := openai.New(srv.Client()).WithApiKey("k").WithModel("m").WithURL(srv.URL)

	invoke(t.Context(), t, m, tacklr.ModelRequest{Messages: []*message.Message{
		{Role: message.RoleAssistant, ToolCalls: []message.ToolCall{{ID: "call_1", Name: "a"}, {ID: "call_2", Name: "b"}}},
		{Role: message.RoleTool, ToolCallID: "call_1", Content: "first"},
		{Role: message.RoleTool, ToolCallID: "call_2", Content: "last"},
	}})

	input := inputOf(sent)
	if input[1]["output"] != "first" || !same(input[3]["output"], `[{"prompt_cache_breakpoint":{"mode":"explicit"},"text":"last","type":"input_text"}]`) {
		t.Errorf("outputs = %v and %v, want only the last one a breakpoint", input[1]["output"], input[3]["output"])
	}
}

func TestInvoke_sendsUserMediaAfterTheText(t *testing.T) {
	t.Parallel()
	srv, sent := provider(t, completed, "[DONE]")
	m := openai.New(srv.Client()).WithApiKey("k").WithModel("m").WithURL(srv.URL)

	invoke(t.Context(), t, m, tacklr.ModelRequest{Messages: []*message.Message{
		{Role: message.RoleUser, Content: "read this", ContentParts: []message.ContentPart{
			{Type: message.ContentTypeInputImage},
			{Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: "https://example.com/cat.png", Detail: "low"}},
			{Type: message.ContentTypeInputFile},
			{Type: message.ContentTypeInputFile, FileData: &message.FileData{Data: "QUJD", MIMEType: "application/pdf"}},
		}},
	}})

	want := `[{"text":"read this","type":"input_text"},{"detail":"low","image_url":"https://example.com/cat.png","type":"input_image"},
		{"file_data":"data:application/pdf;base64,QUJD","filename":"document.pdf","type":"input_file"}]`
	if got := inputOf(sent)[0]["content"]; !same(got, want) {
		t.Errorf("content = %v, want the text, then the file", got)
	}
}

func TestInvoke_sendsAUserMessageWithNoUsablePartsAsItsText(t *testing.T) {
	t.Parallel()
	srv, sent := provider(t, completed, "[DONE]")
	m := openai.New(srv.Client()).WithApiKey("k").WithModel("m").WithURL(srv.URL)

	invoke(t.Context(), t, m, tacklr.ModelRequest{Messages: []*message.Message{
		{Role: message.RoleUser, ContentParts: []message.ContentPart{{Type: message.ContentTypeInputImage}, {Type: message.ContentTypeInputFile}}},
	}})

	if got := inputOf(sent)[0]; !same(got, `{"content":"","role":"user"}`) {
		t.Errorf("message = %v, want its empty text", got)
	}
}

func TestInvoke_sendsAReasoningIDOnlyWithItsCiphertext(t *testing.T) {
	t.Parallel()
	srv, sent := provider(t, completed, "[DONE]")
	m := openai.New(srv.Client()).WithApiKey("k").WithModel("m").WithURL(srv.URL)

	invoke(t.Context(), t, m, tacklr.ModelRequest{Messages: []*message.Message{
		{Role: message.RoleReasoning, MessageID: "rs_store", EncryptedContent: "gAAAAABcipher", Content: "plan"},
		{Role: message.RoleReasoning, MessageID: "rs_orphan", Content: "after"},
	}})

	input := inputOf(sent)
	if !same(input[0], `{"encrypted_content":"gAAAAABcipher","id":"rs_store","summary":[{"text":"plan","type":"summary_text"}],"type":"reasoning"}`) ||
		!same(input[1], `{"summary":[{"text":"after","type":"summary_text"}],"type":"reasoning"}`) {
		t.Errorf("reasoning = %v, want the id with its ciphertext only", input)
	}
}

func TestInvoke_sendsToolsAsStrictFunctions(t *testing.T) {
	t.Parallel()
	srv, sent := provider(t, completed, "[DONE]")
	m := openai.New(srv.Client()).WithApiKey("k").WithModel("m").WithURL(srv.URL)
	greet := tacklr.NewTool(tacklr.ToolConfig{Name: "greet", Namespace: "ado", Handler: func(context.Context) (string, error) { return "", nil }})

	invoke(t.Context(), t, m, tacklr.ModelRequest{Messages: hello().Messages, Tools: []*tacklr.Tool{greet}})

	tools, _ := sent.body["tools"].([]any)
	tool, _ := tools[0].(map[string]any)
	if len(tools) != 1 || tool["name"] != "ado__greet" || tool["type"] != "function" || tool["strict"] != true || tool["parameters"] == nil {
		t.Errorf("tools = %v, want the namespaced tool as a strict function", sent.body["tools"])
	}
}

// TestInvoke_streamsEachOutputItemAsAChunk: text deltas are messages on any
// item, reasoning deltas, summaries and reasoning text are reasoning, a call
// keeps its call id or takes its item id and its namespace from its name, a
// done message is complete, an item
// whose shape does not parse is left out, and the end reports the usage.
func TestInvoke_streamsEachOutputItemAsAChunk(t *testing.T) {
	t.Parallel()
	srv, _ := provider(t,
		`{"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`{"type":"response.output_text.delta","item_id":"rs_1","delta":"<think>internal</think>"}`,
		`{"type":"response.output_item.added","item":{"id":"msg_1","type":"message"}}`,
		`{"type":"response.output_text.delta","delta":"Hello"}`,
		`{"type":"response.reasoning_text.delta","item_id":"rs_2","delta":"think"}`,
		`{"type":"response.reasoning_summary_text.delta","item_id":"rs_2","delta":"sum"}`,
		`{"type":"response.output_item.done","item":{"id":"rs_3","type":"reasoning","summary":[{"type":"summary_text","text":""},{"type":"summary_text","text":"final summary"}]}}`,
		`{"type":"response.output_item.done","item":{"id":"rs_4","type":"reasoning","content":[{"type":"reasoning_text","text":""},{"type":"reasoning_text","text":"plain"}]}}`,
		`{"type":"response.output_item.done","item":{"id":"rs_5","type":"reasoning","summary":"not a list"}}`,
		`{"type":"response.output_item.done","item":{"type":5}}`,
		`{"type":"response.output_item.done","item":{"type":"function_call","arguments":5}}`,
		`{"type":"response.output_item.done","item":{"type":"function_call","id":"fc_y","call_id":"call_y","arguments":"{}","name":"ado__echo"}}`,
		`{"type":"response.output_item.done","item":{"id":"msg_0","type":"message"}}`,
		`{"type":"response.output_item.done","item":{"type":"function_call","status":"incomplete","arguments":"{","call_id":"call_x","name":"echo"}}`,
		`{"type":"response.output_item.done","item":{"id":"msg_m","type":"message","content":[{"type":"refusal","refusal":"x"},{"type":"output_text","text":"hi"}]}}`,
		`{"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":10,"output_tokens":5,"output_tokens_details":{"reasoning_tokens":2}}}}`,
		"[DONE]",
	)
	m := openai.New(srv.Client()).WithApiKey("k").WithModel("gpt-4o").WithURL(srv.URL)

	chunks := invoke(t.Context(), t, m, hello())

	var got []string
	for _, c := range chunks {
		line := fmt.Sprintf("%s %s %q complete=%v", c.Type, c.MessageId, c.Content, c.IsComplete)
		for _, tc := range c.ToolCalls {
			name := tc.Name
			if tc.Namespace != "" {
				name = tc.Namespace + " " + tc.Name
			}
			line += fmt.Sprintf(" call %s %s", tc.ID, name)
		}
		if c.Type == session.EventComplete {
			line += fmt.Sprint(" tokens ", c.Usage.Input, c.Usage.Output, c.Usage.Reasoning)
		}
		got = append(got, line)
	}
	want := []string{
		`message rs_1 "<think>internal</think>" complete=false`,
		`message msg_1 "Hello" complete=false`,
		`reasoning rs_2 "think" complete=false`,
		`reasoning rs_2 "sum" complete=false`,
		`reasoning rs_3 "final summary" complete=true`,
		`reasoning rs_4 "plain" complete=true`,
		`function_call  "" complete=false call call_y ado echo`,
		`message msg_0 "" complete=true`,
		`function_call  "" complete=false call call_x echo`,
		`message msg_m "hi" complete=true`,
		`complete  "" complete=true tokens 10 5 2`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("chunks =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestInvoke_aFailureEndsInATypedError: an error answer and each way a
// stream can stop without a usable answer end in one error chunk that
// names the stop reason: a limit, a refusal or the context window is its
// sentinel, a rate limit is a network error the runtime retries.
func TestInvoke_aFailureEndsInATypedError(t *testing.T) {
	t.Parallel()
	partial := `{"type":"response.output_text.delta","item_id":"msg","delta":"partial"}`
	answer := func(status int, body string) []string { return []string{fmt.Sprint(status), body} }
	for name, tc := range map[string]struct {
		events []string
		is     error
		says   string
	}{
		"an answer past the context length":         {answer(http.StatusBadRequest, `{"error":{"message":"too long","code":"context_length_exceeded"}}`), session.ErrContextLength, "too long"},
		"a rate limit":                              {answer(http.StatusTooManyRequests, `slow down`), tacklr.ErrNetwork, "slow down"},
		"an answer past the token limit":            {answer(http.StatusBadRequest, `{"error":{"message":"max_tokens is too large"}}`), session.ErrMaxTokens, "max_tokens is too large"},
		"an incomplete response at the token limit": {[]string{`{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}`}, session.ErrMaxTokens, "max_output_tokens"},
		"an incomplete response for another reason": {[]string{`{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"other"}}}`}, nil, "response incomplete (other)"},
		"an incomplete response with no reason":     {[]string{`{"type":"response.incomplete","response":{"status":"incomplete"}}`}, nil, "status=incomplete"},
		"a completed response that is incomplete":   {[]string{`{"type":"response.completed","response":{"status":"incomplete","incomplete_details":{"reason":"max_tokens"}}}`}, session.ErrMaxTokens, "max_tokens"},
		"a failed response the filter stopped":      {[]string{`{"type":"response.failed","incomplete_details":{"reason":"content_filter"}}`}, session.ErrModelRefused, "content_filter"},
		"a failed response with an error":           {[]string{`{"type":"response.failed","error":{"code":"content_filter","message":"blocked by filter"}}`}, session.ErrModelRefused, "blocked by filter"},
		"a failed response with a nested error":     {[]string{`{"type":"response.failed","response":{"error":{"code":"server_error","message":"nested block"}}}`}, nil, "(server_error): nested block"},
		"a failed response with only an error type": {[]string{`{"type":"response.failed","response":{"error":{"type":"server_error"}}}`}, nil, "server_error"},
		"a failed response with a flat error":       {[]string{`{"type":"response.failed","response":{"error_message":"flat failure","error_code":"bad_input"}}`}, nil, "(bad_input): flat failure"},
		"an error event":                            {[]string{partial, `{"type":"error","error":{"message":"provider failed mid stream"}}`}, nil, "provider failed mid stream"},
		"a message that only refuses":               {[]string{`{"type":"response.output_item.done","item":{"id":"msg_r","type":"message","content":[{"type":"refusal","refusal":"I cannot help with that"}]}}`, completed}, session.ErrModelRefused, "I cannot help with that"},
		"a message that refuses with no text":       {[]string{`{"type":"response.output_item.done","item":{"id":"msg_e","type":"message","content":[{"type":"refusal","refusal":""}]}}`, completed}, session.ErrModelRefused, "model refused"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv, _ := provider(t, tc.events...)
			if status, err := strconv.Atoi(tc.events[0]); err == nil {
				srv = testhttp.New(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(status)
					_, _ = io.WriteString(w, tc.events[1])
				}))
			}
			m := openai.New(srv.Client()).WithApiKey("k").WithModel("gpt-4o").WithURL(srv.URL)

			chunks := invoke(t.Context(), t, m, hello())

			last := chunks[len(chunks)-1]
			wantChunks := 1 + strings.Count(strings.Join(tc.events, ""), `"delta":"partial"`)
			if len(chunks) != wantChunks || last.Type != session.EventError || !last.IsComplete || (tc.is != nil && !errors.Is(last.Error, tc.is)) || !strings.Contains(last.Content, tc.says) {
				t.Errorf("chunks = %+v, want %d ending in an error that is %v and says %q", chunks, wantChunks, tc.is, tc.says)
			}
		})
	}
}
