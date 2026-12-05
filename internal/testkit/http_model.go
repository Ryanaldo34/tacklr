package testkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/session"

	"github.com/ryanaldo34/tacklr/message"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/testhttp"
	"github.com/ryanaldo34/tacklr/openai"
)

// Respond is a provider's script for one request: msgs is the request as
// the provider got it (the system prompt is its first message), tools the
// names of the tools it offers, and ch the chunks of the answer, sent as
// SSE. A Fail chunk before any other is the provider's HTTP error answer.
type Respond func(ctx context.Context, msgs []*message.Message, tools []string, ch chan<- tacklr.LLMResponseChunk)

// HTTPModel is the real OpenAI-compatible client pointed at a local
// provider that answers with respond and counts a request's content length
// as its tokens, so a test sets the window in characters.
func HTTPModel(tb testing.TB, respond Respond) tacklr.Model {
	tb.Helper()
	return newHTTPModel(tb, "gpt-4o", respond, contentTokens)
}

// TextHTTPModel is HTTPModel on a model id that accepts text only.
func TextHTTPModel(tb testing.TB, respond Respond) tacklr.Model {
	tb.Helper()
	return newHTTPModel(tb, "text-only", respond, contentTokens)
}

// CountedHTTPModel is HTTPModel whose provider counts a request's tokens
// with count: its token-count endpoint answers the count, or HTTP 500 when
// count fails, and each response reports the count as its input tokens. A
// nil count is a provider with no token-count endpoint (HTTP 404) whose
// responses report the request's content length.
func CountedHTTPModel(tb testing.TB, respond Respond, count func(msgs []*message.Message) (int, error)) tacklr.Model {
	tb.Helper()
	return newHTTPModel(tb, "gpt-4o", respond, count)
}

// contentTokens counts a request's content length as its tokens.
func contentTokens(msgs []*message.Message) (int, error) {
	return ContentTokenEstimate(msgs), nil
}

func newHTTPModel(tb testing.TB, model string, respond Respond, count func(msgs []*message.Message) (int, error)) tacklr.Model {
	tb.Helper()
	usage := count
	if usage == nil {
		usage = contentTokens
	}
	inputTokens := func(body []byte) int {
		msgs, _ := messagesFromResponses(body)
		n, _ := usage(msgs)
		return n
	}
	life, cancelLife := context.WithCancel(context.Background())
	srv := testhttp.New(tb, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/input_tokens") {
			if count == nil {
				http.NotFound(w, r)
				return
			}
			body, _ := io.ReadAll(r.Body)
			msgs, _ := messagesFromResponses(body)
			n, err := count(msgs)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]int{"input_tokens": n})
			return
		}
		body, _ := io.ReadAll(r.Body)
		msgs, tools := messagesFromResponses(body)
		reqCtx, cancelReq := context.WithCancel(life)
		defer cancelReq()
		stop := context.AfterFunc(r.Context(), cancelReq)
		defer stop()
		ch := make(chan tacklr.LLMResponseChunk, 8)
		go func() {
			defer close(ch)
			if respond != nil {
				respond(reqCtx, msgs, tools, ch)
			}
		}()
		flush := func() {
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
		sse := &events{w: w}
		for c := range ch {
			if f, ok := errors.AsType[Failure](c.Error); ok && !sse.started {
				w.WriteHeader(f.Status)
				_, _ = io.WriteString(w, f.Body)
				cancelReq()
				for range ch {
				}
				return
			}
			sse.write(c)
			flush()
		}
		sse.begin()
		_, _ = io.WriteString(w, completedSSE(inputTokens(body)))
		flush()
	}))
	tb.Cleanup(cancelLife)
	return openai.New(srv.Client()).
		WithApiKey("test-key").
		WithModel(model).
		WithURL(srv.URL)
}

// completedSSE ends a response, reporting its input tokens as a provider
// does: the same count the token-count endpoint gives for the request.
func completedSSE(inputTokens int) string {
	return fmt.Sprintf("data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":%d,\"output_tokens\":1}}}\n\n", inputTokens)
}

// events writes chunks as a Responses API event stream. A completed
// message or reasoning item carries the text its deltas streamed.
type events struct {
	w             http.ResponseWriter
	started       bool
	text, thought strings.Builder
}

func (e *events) begin() {
	if e.started {
		return
	}
	e.started = true
	e.w.Header().Set("Content-Type", "text/event-stream")
	e.w.WriteHeader(http.StatusOK)
}

func (e *events) send(event map[string]any) {
	data, _ := json.Marshal(event)
	_, _ = io.WriteString(e.w, "data: "+string(data)+"\n\n")
}

func (e *events) write(c tacklr.LLMResponseChunk) {
	e.begin()
	switch c.Type {
	case session.EventFunctionCall:
		for _, tc := range c.ToolCalls {
			e.send(map[string]any{"type": "response.output_item.done", "item": map[string]any{
				"type": "function_call", "call_id": tc.ID,
				"name": message.QualifiedName(tc.Namespace, tc.Name), "arguments": tc.Arguments, "status": "completed",
			}})
		}
	case session.EventReasoning:
		if c.Content != "" {
			e.thought.WriteString(c.Content)
			e.send(map[string]any{"type": "response.reasoning_summary_text.delta", "item_id": "rs_1", "delta": c.Content})
		}
		if c.IsComplete {
			e.send(map[string]any{"type": "response.output_item.done", "item": map[string]any{
				"id": "rs_1", "type": "reasoning", "summary": []map[string]string{{"type": "summary_text", "text": e.thought.String()}},
			}})
		}
	case session.EventMessage:
		if c.Content != "" {
			e.text.WriteString(c.Content)
			e.send(map[string]any{"type": "response.output_text.delta", "item_id": "msg_1", "delta": c.Content})
		}
		if c.IsComplete {
			e.send(map[string]any{"type": "response.output_item.done", "item": map[string]any{
				"id": "msg_1", "type": "message", "status": "completed", "content": []map[string]string{{"type": "output_text", "text": e.text.String()}},
			}})
		}
	case session.EventError:
		e.send(map[string]any{"type": "response.failed", "response": map[string]any{
			"status": "failed", "error": map[string]string{"message": c.Error.Error(), "code": "server_error"},
		}})
	}
}

func messagesFromResponses(body []byte) ([]*message.Message, []string) {
	var req struct {
		Input json.RawMessage `json:"input"`
		Tools json.RawMessage `json:"tools"`
	}
	_ = json.Unmarshal(body, &req)
	var raws []json.RawMessage
	_ = json.Unmarshal(req.Input, &raws)
	var msgs []*message.Message
	var calls []message.ToolCall
	flush := func() {
		if len(calls) == 0 {
			return
		}
		msgs = append(msgs, &message.Message{Role: message.RoleAssistant, ToolCalls: calls})
		calls = nil
	}
	for _, raw := range raws {
		var item struct {
			Type      string          `json:"type"`
			Role      string          `json:"role"`
			Content   json.RawMessage `json:"content"`
			CallID    string          `json:"call_id"`
			Name      string          `json:"name"`
			Arguments string          `json:"arguments"`
			Output    json.RawMessage `json:"output"`
		}
		_ = json.Unmarshal(raw, &item)
		switch {
		case item.Type == "function_call":
			ns, name := message.SplitQualified(item.Name)
			calls = append(calls, message.ToolCall{ID: item.CallID, Name: name, Namespace: ns, Arguments: item.Arguments})
		case item.Type == "function_call_output":
			flush()
			msgs = append(msgs, &message.Message{Role: message.RoleTool, Content: textContent(item.Output), ToolCallID: item.CallID})
		case item.Role != "":
			flush()
			text, parts := messageContent(item.Content)
			msgs = append(msgs, &message.Message{Role: message.Role(item.Role), Content: text, ContentParts: parts})
		}
	}
	flush()
	return msgs, toolNames(req.Tools)
}

// toolNames are the names of the tools a request offers, as it sent them.
func toolNames(raw json.RawMessage) []string {
	var defs []struct {
		Name string `json:"name"`
	}
	_ = json.Unmarshal(raw, &defs)
	names := make([]string, len(defs))
	for i, d := range defs {
		names[i] = d.Name
	}
	return names
}

func messageContent(raw json.RawMessage) (string, []message.ContentPart) {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s, nil
	}
	var parts []struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		ImageURL string `json:"image_url"`
		Detail   string `json:"detail"`
		Filename string `json:"filename"`
		FileData string `json:"file_data"`
		FileID   string `json:"file_id"`
	}
	_ = json.Unmarshal(raw, &parts)
	var b strings.Builder
	var out []message.ContentPart
	for _, p := range parts {
		switch p.Type {
		case "input_text", "output_text", "":
			b.WriteString(p.Text)
		case "input_image":
			out = append(out, message.ContentPart{
				Type:     message.ContentTypeInputImage,
				ImageURL: &message.ImageURL{URL: p.ImageURL, Detail: p.Detail},
			})
		case "input_file":
			out = append(out, message.ContentPart{
				Type: message.ContentTypeInputFile,
				FileData: &message.FileData{
					Data:     p.FileData,
					Filename: p.Filename,
					FileID:   p.FileID,
					MIMEType: message.MIMEFromDataURL(p.FileData),
				},
			})
		}
	}
	return b.String(), out
}

func textContent(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var parts []struct {
		Text string `json:"text"`
	}
	_ = json.Unmarshal(raw, &parts)
	var b strings.Builder
	for _, p := range parts {
		b.WriteString(p.Text)
	}
	return b.String()
}
