package tacklr_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/harness"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// lookup is a read tool of a minute's timeout that finds "found".
func lookup() *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{
		Name: "lookup", DisplayName: "Look up {q}", Category: message.ToolCategoryRead, Timeout: time.Minute,
		Handler: func(context.Context) (string, error) { return "found", nil },
	})
}

// TestInfer_streamsAReplyAsDeltasThenItsCompleteMessages: Infer streams
// the reply's text as deltas at their offsets, then each complete message
// with its full text and each call as its tool presents it, and returns
// its messages and its calls.
func TestInfer_streamsAReplyAsDeltasThenItsCompleteMessages(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t, []openaitest.Chunk{
		openaitest.Reasoning("think"),
		openaitest.Text("hel", "lo"),
		openaitest.Calls(message.ToolCall{ID: "c1", Name: "lookup", Arguments: `{"q":"x"}`}),
	})
	h := linked(t, agent{profile: profile{Model: model, Window: 8192}, tools: []*tacklr.Tool{lookup()}}, harness.Turn{ID: "infer"})
	st := prompt(t, h, harness.State{}, "go")
	s := newStream(t)

	got, _, _, err := h.Infer(t.Context(), st, s.out)

	var roles []message.Role
	for _, m := range got.Messages {
		roles = append(roles, m.Role)
	}
	if err != nil || !slices.Equal(roles, []message.Role{message.RoleReasoning, message.RoleAssistant, message.RoleAssistant}) ||
		!slices.Equal(contents(got.Messages), []string{"think", "hello", ""}) || got.Calls[0].In.Tool.Name != "lookup" {
		t.Fatalf("round = %+v %v, want the reasoning, the text, then the call", got, err)
	}
	var texts []string
	var presented message.ToolCall
	for _, ev := range s.events() {
		switch ev.Type {
		case session.EventMessage:
			texts = append(texts, fmt.Sprintf("%v:%s", ev.Delta, ev.Content))
		case session.EventFunctionCall:
			presented = ev.ToolCalls[0]
		}
	}
	if !slices.Equal(texts, []string{"true:hel", "true:lo", "false:hello"}) || presented.Title != "Look up x" || presented.Category != message.ToolCategoryRead {
		t.Fatalf("events %q, call %+v; want the deltas, the full text, and the call as its tool presents it", texts, presented)
	}
}

// TestInfer_aCancelWhileTheModelStreamsFailsTheStep: a step whose
// context ends while the reply streams fails with the cancel.
func TestInfer_aCancelWhileTheModelStreamsFailsTheStep(t *testing.T) {
	t.Parallel()
	// Arrange
	ctx, cancel := context.WithCancel(t.Context())
	model := openaitest.HTTPModel(t, func(req context.Context, _ []*message.Message, _ []string, ch chan<- openaitest.Chunk) {
		cancel()
		<-req.Done()
	})
	h := linked(t, agent{profile: profile{Model: model, Window: 8192}}, harness.Turn{ID: "cancel"})
	st := prompt(t, h, harness.State{}, "go")

	// Act
	r, _, _, err := h.Infer(ctx, st, newStream(t).out)

	// Assert
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("infer = %+v %v, want the cancel", r, err)
	}
}

// TestCommit_aPromptPastAnOpenRoundCancelsItsOpenCalls: a round committed
// with a call that has no result (a prompt moved past it) gives that call a
// cancelled result, then commits the prompt. A commit with an ended
// context, content the model does not take or content no model can read,
// fails and changes nothing.
func TestCommit_aPromptPastAnOpenRoundCancelsItsOpenCalls(t *testing.T) {
	t.Parallel()
	gate := tacklr.NewTool(tacklr.ToolConfig{Name: "gate", Middleware: []tacklr.Middleware{tacklr.AskPermission}, Handler: func(context.Context) (string, error) { return "gate-ok", nil }})
	free := tacklr.NewTool(tacklr.ToolConfig{Name: "free", Handler: func(context.Context) (string, error) { return "free-ok", nil }})
	h := linked(t, agent{profile: profile{Model: openaitest.TextHTTPModel(t, nil), Window: 8192}, tools: []*tacklr.Tool{gate, free}}, harness.Turn{ID: "cancel-round"})
	st := prompt(t, h, harness.State{}, "go")
	out := newStream(t).out
	r := round(t, h, st, call("g1", "gate", "{}"), call("f1", "free", "{}"))
	asks, complete := r.Asks(), r.Complete()
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	image := &message.Message{Role: message.RoleUser, ContentParts: []message.ContentPart{{
		Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: "data:image/png;base64,AAAA"},
	}}}
	imageless := &message.Message{Role: message.RoleUser, ContentParts: []message.ContentPart{{Type: message.ContentTypeInputImage}}}
	in := harness.CommitIn{Round: r, Users: []*message.Message{userMsg("instead")}}

	var failures []error
	var unchanged []string
	for _, c := range []struct {
		ctx context.Context
		in  harness.CommitIn
	}{{ended, in}, {t.Context(), harness.CommitIn{Users: []*message.Message{image}}}, {t.Context(), harness.CommitIn{Users: []*message.Message{imageless}}}} {
		failed, _, err := h.Commit(c.ctx, st, c.in, out)
		failures, unchanged = append(failures, err), append(unchanged, contents(failed.Window)...)
	}
	st, _, err := h.Commit(t.Context(), st, in, out)

	if len(asks) != 1 || asks[0].CallID != "g1" || complete || !errors.Is(failures[0], context.Canceled) || failures[1] == nil || !strings.Contains(failures[1].Error(), "image/png") || !errors.Is(failures[2], tacklr.ErrInvalid) {
		t.Fatalf("asks %+v, failed commits = %v; want the gate asking, then the cancel, the unsupported content and the unreadable content", asks, failures)
	}
	if got := contents(st.Window); err != nil || !slices.Equal(unchanged, []string{"go", "go", "go"}) ||
		!slices.Equal(got, []string{"go", "", "gate: interrupted by the user", "free-ok", "instead"}) {
		t.Fatalf("windows %q after failed commits, then %q %v; want the State as it was, then the interrupted gate, the free result and the new prompt", unchanged, got, err)
	}
}

// TestCommit_failsARoundTooLargeWithNoResultToCut: a prompt too large for
// the window has no result to cut, so its commit fails.
func TestCommit_failsARoundTooLargeWithNoResultToCut(t *testing.T) {
	t.Parallel()
	model, _ := counted(t, windowTokens)
	h := linked(t, agent{profile: profile{Model: model, Window: 500}}, harness.Turn{ID: "too-large"})
	st := prompt(t, h, harness.State{}, "go")

	_, _, err := h.Commit(t.Context(), st, harness.CommitIn{Users: []*message.Message{userMsg(strings.Repeat("x", 2000))}}, newStream(t).out)

	if err == nil || !strings.Contains(err.Error(), "the round needs") {
		t.Fatalf("commit = %v, want it refused", err)
	}
}
