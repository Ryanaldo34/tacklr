// Package openaitest fakes an OpenAI Responses API provider over HTTP for
// tests: the real openai client talks to a local server that decodes each
// request and streams a scripted answer, both with openai's own wire
// types, so a test exercises the client end to end.
package openaitest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/model"
	"github.com/ryanaldo34/tacklr/engine/internal/model/openai"
	"github.com/ryanaldo34/tacklr/engine/internal/model/openai/internal/wire"
	"github.com/ryanaldo34/tacklr/message"
)

// Chunk is one item of a scripted provider's answer, which the provider
// sends as Responses API events: a message or reasoning item (Text,
// Reasoning), the tool calls of a function call (Calls), or a failure
// (Fail).
type Chunk struct {
	kind  chunkKind
	parts []string
	calls []message.ToolCall
	fail  *Failure
}

type chunkKind int

const (
	chunkText chunkKind = iota
	chunkReasoning
	chunkCalls
	chunkFail
)

// Text is a message streamed as one delta per part, then complete with
// their text.
func Text(parts ...string) Chunk {
	return Chunk{kind: chunkText, parts: parts}
}

// Reasoning is a reasoning item streamed as one delta per part, then
// complete with their text.
func Reasoning(parts ...string) Chunk {
	return Chunk{kind: chunkReasoning, parts: parts}
}

// Failure is a provider's HTTP error answer: its status and its body.
type Failure struct {
	Status int
	Body   string
}

// Fail is a reply that the provider answers with HTTP status and body
// before any other chunk, else a response.failed event with body; the
// client classifies either as it would a real provider's.
func Fail(status int, body string) Chunk {
	return Chunk{kind: chunkFail, fail: &Failure{Status: status, Body: body}}
}

// Call is a call of tool name with args, by id.
func Call(id, name, args string) message.ToolCall {
	return message.ToolCall{ID: id, Name: name, Arguments: args}
}

// Calls is a reply that makes calls.
func Calls(calls ...message.ToolCall) Chunk {
	return Chunk{kind: chunkCalls, calls: calls}
}

// Respond is a provider's script for one request: msgs is the request as
// the provider got it (the system prompt is its first message), tools the
// names of the tools it offers, and ch the chunks of the answer, sent as
// SSE. ctx ends when the client stops reading.
type Respond func(ctx context.Context, msgs []*message.Message, tools []string, ch chan<- Chunk)

// Reply is what a scripted model answers to a conversation.
type Reply func(msgs []*message.Message) Chunk

// HTTPModel is the real openai client pointed at a local provider that
// answers with respond and counts a request's content length as its
// tokens (ContentTokenEstimate), so a test sets the window in characters.
func HTTPModel(tb testing.TB, respond Respond) model.Model {
	tb.Helper()
	return newHTTPModel(tb, "gpt-4o", respond, contentTokens)
}

// TextHTTPModel is HTTPModel on a model id that accepts text only.
func TextHTTPModel(tb testing.TB, respond Respond) model.Model {
	tb.Helper()
	return newHTTPModel(tb, "text-only", respond, contentTokens)
}

// CountedHTTPModel is HTTPModel whose provider counts a request's tokens
// with count: its token-count endpoint answers the count, or HTTP 500 when
// count fails, and each response reports the count as its input tokens. A
// nil count is a provider with no token-count endpoint (HTTP 404) whose
// responses report the request's content length.
func CountedHTTPModel(tb testing.TB, respond Respond, count func(msgs []*message.Message) (int, error)) model.Model {
	tb.Helper()
	return newHTTPModel(tb, "gpt-4o", respond, count)
}

// URL is the base URL of a local provider that answers with respond and
// counts a request's content length as its tokens, for a client the test
// does not build itself: an engine builds its own from a registration.
func URL(tb testing.TB, respond Respond) string {
	tb.Helper()
	return serve(tb, respond, contentTokens)
}

// ScriptedURL is URL answering each request with reply (nil: "ok").
func ScriptedURL(tb testing.TB, reply Reply) string {
	tb.Helper()
	return URL(tb, scripted(reply))
}

func scripted(reply Reply) Respond {
	return func(_ context.Context, msgs []*message.Message, _ []string, ch chan<- Chunk) {
		if reply == nil {
			ch <- Text("ok")
			return
		}
		ch <- reply(msgs)
	}
}

// Request is one request as a Script's provider got it: its messages,
// the system prompt first, and the names of the tools it offers.
type Request struct {
	Messages []*message.Message
	Tools    []string
}

// Script is a provider that answers its n-th request with the n-th of
// Replies, a request after the last with "done", and keeps each request.
type Script struct {
	Replies [][]Chunk

	mu       sync.Mutex
	requests []Request
}

// Respond is the Script's Respond.
func (s *Script) Respond(_ context.Context, msgs []*message.Message, tools []string, ch chan<- Chunk) {
	s.mu.Lock()
	n := len(s.requests)
	s.requests = append(s.requests, Request{Messages: msgs, Tools: tools})
	reply := []Chunk{Text("done")}
	if n < len(s.Replies) {
		reply = s.Replies[n]
	}
	s.mu.Unlock()
	for _, c := range reply {
		ch <- c
	}
}

// Requests are the requests the Script got, in order.
func (s *Script) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// CallThenAnswer calls tool with args, and answers "done: " and the tool's
// result once the call has one.
func CallThenAnswer(tool, args string) Reply {
	return func(msgs []*message.Message) Chunk {
		if last := LastMessage(msgs); last != nil && last.Role == message.RoleTool {
			return Text("done: " + last.Content)
		}
		return Calls(Call(fmt.Sprintf("call-%d", len(msgs)), tool, args))
	}
}

// LastMessage is the last message of msgs, or nil.
func LastMessage(msgs []*message.Message) *message.Message {
	if len(msgs) == 0 {
		return nil
	}
	return msgs[len(msgs)-1]
}

// ToolResults are the results of the tool messages in msgs, in order.
func ToolResults(msgs []*message.Message) []string {
	var out []string
	for _, m := range msgs {
		if m.Role == message.RoleTool {
			out = append(out, m.Content)
		}
	}
	return out
}

// ContentTokenEstimate is the length of msgs' contents: the fake
// provider's token count.
func ContentTokenEstimate(msgs []*message.Message) int {
	n := 0
	for _, m := range msgs {
		n += len(m.Content)
	}
	return n
}

func contentTokens(msgs []*message.Message) (int, error) {
	return ContentTokenEstimate(msgs), nil
}

func newHTTPModel(tb testing.TB, id string, respond Respond, count func(msgs []*message.Message) (int, error)) model.Model {
	tb.Helper()
	return openai.New(nil, openai.Config{URL: serve(tb, respond, count), APIKey: "test-key", Model: id})
}

// serve serves a provider that answers with respond and counts with count
// until the test ends, and is its base URL.
func serve(tb testing.TB, respond Respond, count func(msgs []*message.Message) (int, error)) string {
	tb.Helper()
	usage := count
	if usage == nil {
		usage = contentTokens
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		msgs, tools, err := decode(body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for _, t := range tools {
			if problem := strictProblem(t.Parameters); t.Strict && problem != "" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{
					"type": "invalid_request_error", "code": "invalid_function_parameters",
					"message": fmt.Sprintf("Invalid schema for function '%s': In context=%s.", t.Name, problem),
				}})
				return
			}
		}
		names := make([]string, len(tools))
		for i, t := range tools {
			names[i] = t.Name
		}
		if strings.HasSuffix(r.URL.Path, "/input_tokens") {
			if count == nil {
				http.NotFound(w, r)
				return
			}
			n, err := count(msgs)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]int{"input_tokens": n})
			return
		}
		ctx, cancel := context.WithCancel(tb.Context())
		defer cancel()
		defer context.AfterFunc(r.Context(), cancel)()
		ch := make(chan Chunk, 8)
		go func() {
			defer close(ch)
			respond(ctx, msgs, names, ch)
		}()
		started := false
		send := func(ev wire.Event) {
			if !started {
				started = true
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
			}
			data, _ := json.Marshal(ev)
			_, _ = io.WriteString(w, "data: "+string(data)+"\n\n")
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
		for c := range ch {
			if c.kind == chunkFail && !started {
				http.Error(w, c.fail.Body, c.fail.Status)
				cancel()
				for range ch {
				}
				return
			}
			for _, ev := range events(c) {
				send(ev)
			}
		}
		n, _ := usage(msgs)
		send(wire.Event{Type: "response.completed", Response: wire.Response{Status: "completed", Usage: wire.Usage{InputTokens: n, OutputTokens: 1}}})
	}))
	tb.Cleanup(srv.Close)
	return srv.URL
}

// events are the Responses API events of c.
func events(c Chunk) []wire.Event {
	var out []wire.Event
	item := func(v any) wire.Event {
		raw, _ := json.Marshal(v)
		return wire.Event{Type: "response.output_item.done", Item: raw}
	}
	text := strings.Join(c.parts, "")
	switch c.kind {
	case chunkCalls:
		for _, tc := range c.calls {
			out = append(out, item(wire.FunctionCall{Type: "function_call", CallID: tc.ID, Name: message.QualifiedName(tc.Namespace, tc.Name), Arguments: tc.Arguments, Status: "completed"}))
		}
	case chunkReasoning:
		for _, p := range c.parts {
			out = append(out, wire.Event{Type: "response.reasoning_summary_text.delta", ItemID: "rs_1", Delta: p})
		}
		out = append(out, item(wire.ReasoningItem{Type: "reasoning", ID: "rs_1", Summary: []wire.SummaryPart{{Type: "summary_text", Text: text}}}))
	case chunkText:
		for _, p := range c.parts {
			out = append(out, wire.Event{Type: "response.output_text.delta", ItemID: "msg_1", Delta: p})
		}
		out = append(out, item(wire.OutputMessage{Type: "message", ID: "msg_1", Status: "completed", Content: []wire.OutputPart{{Type: "output_text", Text: text}}}))
	case chunkFail:
		out = append(out, wire.Event{Type: "response.failed", Response: wire.Response{Status: "failed", Error: wire.APIError{Message: c.fail.Body, Code: "server_error"}}})
	}
	return out
}

// strictProblem is why OpenAI refuses schema as a strict tool's: an object
// (at the path it names) that allows other properties or does not require
// each of its properties; empty when it takes it.
func strictProblem(schema map[string]any) string {
	var walk func(s map[string]any, path string) string
	walk = func(s map[string]any, path string) string {
		props, isObject := s["properties"].(map[string]any)
		types, _ := s["type"].([]any)
		if isObject || s["type"] == "object" || slices.Contains(types, any("object")) {
			if s["additionalProperties"] != false {
				return fmt.Sprintf("%s, 'additionalProperties' is required to be supplied and to be false", path)
			}
			required, _ := s["required"].([]any)
			for name := range props {
				if !slices.Contains(required, any(name)) {
					return fmt.Sprintf("%s, 'required' is required to include every key in properties. Missing '%s'", path, name)
				}
			}
		}
		for name, p := range props {
			if sub, _ := p.(map[string]any); sub != nil {
				if problem := walk(sub, path+", 'properties', '"+name+"'"); problem != "" {
					return problem
				}
			}
		}
		if items, _ := s["items"].(map[string]any); items != nil {
			return walk(items, path+", 'items'")
		}
		return ""
	}
	return walk(schema, "()")
}

// decode is the conversation of a request body, its calls grouped into
// one assistant message per run of them, and its tools.
func decode(body []byte) ([]*message.Message, []wire.Tool, error) {
	var req struct {
		Input []json.RawMessage `json:"input"`
		Tools []wire.Tool       `json:"tools"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, nil, err
	}
	var msgs []*message.Message
	var calls []message.ToolCall
	flush := func() {
		if len(calls) > 0 {
			msgs = append(msgs, &message.Message{Role: message.RoleAssistant, ToolCalls: calls})
			calls = nil
		}
	}
	for _, raw := range req.Input {
		var kind struct{ Type, Role string }
		_ = json.Unmarshal(raw, &kind)
		switch {
		case kind.Type == "function_call":
			var fc wire.FunctionCall
			_ = json.Unmarshal(raw, &fc)
			ns, name := message.SplitQualified(fc.Name)
			calls = append(calls, message.ToolCall{ID: fc.CallID, Name: name, Namespace: ns, Arguments: fc.Arguments})
		case kind.Type == "function_call_output":
			flush()
			var out struct {
				wire.FunctionCallOutput
				Output json.RawMessage `json:"output"`
			}
			_ = json.Unmarshal(raw, &out)
			text, _ := content(out.Output)
			msgs = append(msgs, &message.Message{Role: message.RoleTool, Content: text, ToolCallID: out.CallID})
		case kind.Role != "":
			flush()
			var m struct {
				Content json.RawMessage `json:"content"`
			}
			_ = json.Unmarshal(raw, &m)
			text, parts := content(m.Content)
			msgs = append(msgs, &message.Message{Role: message.Role(kind.Role), Content: text, ContentParts: parts})
		}
	}
	flush()
	return msgs, req.Tools, nil
}

// content is a message's content as a string, or as parts: their text
// joined, and their images and files.
func content(raw json.RawMessage) (string, []message.ContentPart) {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s, nil
	}
	var parts []json.RawMessage
	_ = json.Unmarshal(raw, &parts)
	var b strings.Builder
	var out []message.ContentPart
	for _, p := range parts {
		var kind struct{ Type string }
		_ = json.Unmarshal(p, &kind)
		switch kind.Type {
		case "input_image":
			var img wire.InputImage
			_ = json.Unmarshal(p, &img)
			out = append(out, message.ContentPart{Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: img.ImageURL, Detail: img.Detail}})
		case "input_file":
			var f wire.InputFile
			_ = json.Unmarshal(p, &f)
			mime, data, _ := model.ParseDataURL(f.FileData)
			out = append(out, message.ContentPart{Type: message.ContentTypeInputFile, FileData: &message.FileData{Data: data, Filename: f.Filename, FileID: f.FileID, MIMEType: mime}})
		default:
			var t wire.InputText
			_ = json.Unmarshal(p, &t)
			b.WriteString(t.Text)
		}
	}
	return b.String(), out
}
