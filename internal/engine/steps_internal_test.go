package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// lookup is an agent host whose read tool lookup, of a minute's timeout,
// finds "found".
func lookup() agent {
	m := registrytest.Manifest("lookup")
	m.Tools[0].Title, m.Tools[0].Category, m.Tools[0].TimeoutMS = "Look up {q}", string(message.ToolCategoryRead), 60_000
	return agent{manifest: m, host: registrytest.Tools{Tools: map[string]func(registrytest.Call){
		"lookup": func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "found"}) },
	}}}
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
	a := lookup()
	a.profile.Model = model
	h := linked(t, a, turn{ID: "infer"})
	st := prompt(t, h, state{}, "go")
	s := newStream(t)

	got, _, _, err := h.infer(t.Context(), st, s.out)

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

// TestCommit_aPromptPastAnOpenRoundCancelsItsOpenCalls: a round committed
// with a call that has no result (a prompt moved past it) gives that call a
// cancelled result, then commits the prompt. A commit with an ended
// context, content the model does not take or content no model can read,
// fails and changes nothing.
func TestCommit_aPromptPastAnOpenRoundCancelsItsOpenCalls(t *testing.T) {
	t.Parallel()
	m := registrytest.Manifest("gate", "free")
	m.Tools[0].Middleware.Before = true
	h := linked(t, agent{profile: modelSpec{Model: openaitest.TextHTTPModel(t, nil)}, manifest: m, host: registrytest.Tools{
		Tools: map[string]func(registrytest.Call){"free": func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "free-ok"}) }},
		Middleware: func(string, agenthost.Invocation) (any, *agenthost.Error) {
			return agenthost.Instructions{Instructions: []agenthost.Instruction{{Kind: agenthost.InstructAsk}}}, nil
		},
	}}, turn{ID: "cancel-round"})
	st := prompt(t, h, state{}, "go")
	out := newStream(t).out
	r := roundOf(t, h, st, call("g1", "gate", "{}"), call("f1", "free", "{}"))
	asks, complete := r.asks(), r.complete()
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	image := &message.Message{Role: message.RoleUser, ContentParts: []message.ContentPart{{
		Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: "data:image/png;base64,AAAA"},
	}}}
	imageless := &message.Message{Role: message.RoleUser, ContentParts: []message.ContentPart{{Type: message.ContentTypeInputImage}}}
	in := commitIn{Round: r, Users: []*message.Message{userMsg("instead")}}

	var failures []error
	var unchanged []string
	for _, c := range []struct {
		ctx context.Context
		in  commitIn
	}{{ended, in}, {t.Context(), commitIn{Users: []*message.Message{image}}}, {t.Context(), commitIn{Users: []*message.Message{imageless}}}} {
		failed, _, err := h.commit(c.ctx, st, c.in, out)
		failures, unchanged = append(failures, err), append(unchanged, contents(failed.Window)...)
	}
	st, _, err := h.commit(t.Context(), st, in, out)

	if len(asks) != 1 || asks[0].CallID != "g1" || complete || !errors.Is(failures[0], context.Canceled) || failures[1] == nil || !strings.Contains(failures[1].Error(), "image/png") || !errors.Is(failures[2], fault.ErrInvalid) {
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
	h := linked(t, agent{profile: modelSpec{Model: model, Window: 500}}, turn{ID: "too-large"})
	st := prompt(t, h, state{}, "go")

	_, _, err := h.commit(t.Context(), st, commitIn{Users: []*message.Message{userMsg(strings.Repeat("x", 2000))}}, newStream(t).out)

	if err == nil || !strings.Contains(err.Error(), "the round needs") {
		t.Fatalf("commit = %v, want it refused", err)
	}
}
