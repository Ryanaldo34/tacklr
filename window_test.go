package tacklr_test

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/brain/storetest"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
)

// knowledge is an empty Brain.
func knowledge(t *testing.T) *brain.Engine {
	t.Helper()
	eng, err := brain.NewEngine(brain.NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	return eng
}

// overPressure is the harness of a session with a Brain and its State: a
// planned goal and two large prompts that a 100-character follow-up
// takes past the window's pressure. The model counts with count and
// answers reply.
func overPressure(t *testing.T, count func([]*message.Message) (int, error), reply ...[]openaitest.Chunk) (*tacklr.Harness, tacklr.State) {
	t.Helper()
	model, _ := counted(t, count, reply...)
	opts := tacklr.AgentOptions{Model: model, ModelRetry: tacklr.Retry{Attempts: 1}, MaxWindowSize: 1000, Brain: knowledge(t), SearchNamespace: storetest.Namespace(t, "org", "acme")}
	h, st := planned(t, "collapse", opts, tacklr.Todo{Title: "t"})
	st = prompt(t, h, st, strings.Repeat("a", 350))
	return h, prompt(t, h, st, strings.Repeat("b", 350)+" "+collapsedToken)
}

// archives reports whether keeps keep the session's messages, one of
// which has each of subs.
func archives(keeps []tacklr.Keep, session string, subs ...string) bool {
	return len(keeps) == 1 && keeps[0].Session == session && slices.ContainsFunc(keeps[0].Messages, func(m brain.SessionMessage) bool {
		return containsAll(string(m.Body), subs...)
	})
}

const collapsedToken = "unique-collapsed-token"

// TestCommit_collapsesAWindowOverPressureIntoASavedSummary: a round that
// takes the window past its pressure collapses everything after the goal
// and the plan into one summary. With a Brain the collapsed messages are
// this session's messages to save, and the summary points at search.
func TestCommit_collapsesAWindowOverPressureIntoASavedSummary(t *testing.T) {
	t.Parallel()
	h, st := overPressure(t, windowTokens, []openaitest.Chunk{openaitest.Text("summary")})

	st, keeps, err := h.Commit(t.Context(), st, tacklr.CommitIn{Users: []*message.Message{userMsg(strings.Repeat("f", 100))}}, newStream(t).out)

	window := st.Window
	if err != nil || len(window) != 4 || !isPlan(window[1]) || !strings.Contains(window[2].Content, "Use the search tool") || window[3].Content != strings.Repeat("f", 100) {
		t.Fatalf("window = %q %v, want the goal, the plan, a summary that points at search, and the round", contents(window), err)
	}
	if !archives(keeps, "collapse", collapsedToken) {
		t.Fatalf("keeps %+v; want the collapsed messages saved", keeps)
	}
}

// TestCommit_aFailureDuringWindowUpkeepFailsTheCommit: a count or a
// summary request that fails stops the collapse, and the commit fails.
func TestCommit_aFailureDuringWindowUpkeepFailsTheCommit(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		count func([]*message.Message) (int, error)
		reply openaitest.Chunk
		fail  string
	}{
		{name: "a count", count: failAfter(3), reply: openaitest.Text("summary"), fail: "count tokens"},
		{name: "a summary request", count: windowTokens, reply: openaitest.Fail(http.StatusBadGateway, "stream failed"), fail: "context compress stream failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h, st := overPressure(t, tc.count, []openaitest.Chunk{tc.reply})
			in := tacklr.CommitIn{Users: []*message.Message{userMsg(strings.Repeat("f", 100))}}

			_, _, err := h.Commit(t.Context(), st, in, newStream(t).out)

			if err == nil || !strings.Contains(err.Error(), tc.fail) {
				t.Fatalf("commit = %v, want %q", err, tc.fail)
			}
		})
	}
}

// TestCompleteTodo_handsOffTheRestOfThePlan: completing a todo while
// others are open rebuilds the window as the goal, the plan, the model's
// handoff and a nudge to continue; the messages it replaces are this
// session's messages to save, with their text and their calls' results.
// Completing the last open todo keeps the window.
func TestCompleteTodo_handsOffTheRestOfThePlan(t *testing.T) {
	t.Parallel()
	// Arrange
	const token = "unique-retain-handoff-token"
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Text("the handoff")})
	lookup := tacklr.NewTool(tacklr.ToolConfig{Name: "lookup", Handler: func(context.Context) (string, error) { return token, nil }})
	opts := tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Brain: knowledge(t), SearchNamespace: storetest.Namespace(t, "org", "acme"), Tools: []*tacklr.Tool{lookup}}
	h, st := planned(t, "handoff", opts, tacklr.Todo{Title: "A", Description: "first"}, tacklr.Todo{Title: "B", Status: tacklr.TodoStatusCompleted}, tacklr.Todo{Title: "C", Description: "next"})
	parts := &message.Message{Role: message.RoleUser, ContentParts: []message.ContentPart{
		{Type: message.ContentTypeInputText, Text: "look it up"},
		{Type: message.ContentTypeInputText},
		{Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: "data:image/png;base64,AAAA"}},
	}}
	st, _ = commit(t, h, st, tacklr.CommitIn{Users: []*message.Message{parts}})
	st, _ = commit(t, h, st, tacklr.CommitIn{Round: round(t, h.ToolRunner, st, call("call-session-1", "lookup", `{"q":"x"}`))})
	first := round(t, h.ToolRunner, st, call("c3", "complete_todo", `{"title":"A"}`))

	// Act
	handedOff, keeps, firstErr := h.Commit(t.Context(), st, tacklr.CommitIn{Round: first}, newStream(t).out)
	last := round(t, h.ToolRunner, handedOff, call("c4", "complete_todo", `{"title":"C"}`))
	kept, _, lastErr := h.Commit(t.Context(), handedOff, tacklr.CommitIn{Round: last}, newStream(t).out)

	// Assert
	window := handedOff.Window
	if firstErr != nil || !strings.Contains(text(first.Calls[0].Out), `now starting "C"`) || len(window) != 4 ||
		window[0].Content != "goal" || !isPlan(window[1]) || window[2].Content != "the handoff" || !strings.Contains(window[3].Content, "Continue executing") {
		t.Fatalf("handoff = %v %q, window %q; want the goal, the plan, the handoff and the nudge", firstErr, text(first.Calls[0].Out), contents(window))
	}
	if !archives(keeps, "handoff", "call-session-1", token) || !archives(keeps, "handoff", "look it up") {
		t.Fatalf("keeps %+v; want the handed-off prompt and result saved", keeps)
	}
	if lastErr != nil || !strings.Contains(text(last.Calls[0].Out), "All todos completed") || len(kept.Window) != 6 {
		t.Fatalf("complete the last todo = %v %q, window %q; want the window kept with the round", lastErr, text(last.Calls[0].Out), contents(kept.Window))
	}
}

// TestHandoff_fallsBackToThePlanWhenTheModelGivesNoHandoff: a handoff
// request that fails installs a handoff written from the plan.
func TestHandoff_fallsBackToThePlanWhenTheModelGivesNoHandoff(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Fail(http.StatusBadGateway, "handoff stream failed")})
	h, st := planned(t, "fallback", tacklr.AgentOptions{Model: model, ModelRetry: tacklr.Retry{Attempts: 1}, MaxWindowSize: 8192}, tacklr.Todo{Title: "First"}, tacklr.Todo{Title: "Ship", Description: "finish"})
	r := round(t, h.ToolRunner, st, call("c1", "complete_todo", `{"title":"First"}`))

	st, _, err := h.Commit(t.Context(), st, tacklr.CommitIn{Round: r}, newStream(t).out)

	if window := st.Window; err != nil || len(window) != 4 || !strings.Contains(window[2].Content, "2. [in_progress] Ship\n   Description: finish") {
		t.Fatalf("handoff = %v, window %q, want the goal, the plan, the fallback handoff and the nudge", err, contents(window))
	}
}

// TestCommit_sizesTheWindowFromUsageWhenTheProviderCannotCount: with a
// provider that has no token-count endpoint, each commit is sized from
// the input tokens the last response reported, plus the size of what was
// added since. A round that takes the window over pressure collapses it
// into a summary, and a result too large for the window is cut to fit.
// The round's reasoning was about the window the summary replaced, so the
// round keeps only its call and result.
func TestCommit_sizesTheWindowFromUsageWhenTheProviderCannotCount(t *testing.T) {
	t.Parallel()
	// Arrange
	const window = 100_000
	big := tacklr.NewTool(tacklr.ToolConfig{Name: "big", Handler: func(context.Context) (string, error) {
		return strings.Repeat("x", 2*window), nil
	}})
	thought := openaitest.Reasoning("read it all")
	p := &provider{replies: [][]openaitest.Chunk{{openaitest.Text("reading")}, {thought, openaitest.Calls(call("b1", "big", "{}"))}, {openaitest.Text("summary")}}}
	model := openaitest.CountedHTTPModel(t, p.respond, nil)
	h := harness(t, tacklr.AgentOptions{Model: model, MaxWindowSize: window, Tools: []*tacklr.Tool{big}}, tacklr.Turn{ID: "uncounted"})
	st := prompt(t, h, tacklr.State{}, "go")
	out := newStream(t).out
	reading, _, _, err := h.Infer(t.Context(), st, out)
	if err != nil {
		t.Fatal(err)
	}
	st, _ = commit(t, h, st, tacklr.CommitIn{Round: reading})
	r, _, _, err := h.Infer(t.Context(), st, out)
	if err != nil {
		t.Fatal(err)
	}
	r.Calls[0].Out = run(t, h.ToolRunner, st, r.Calls[0].In)

	// Act
	st, _, err = h.Commit(t.Context(), st, tacklr.CommitIn{Round: r}, out)

	// Assert
	got := st.Window
	cut := got[len(got)-1].Content
	if err != nil || len(got) != 4 || !strings.HasPrefix(got[1].Content, "CONVERSATION SUMMARY") || len(got[2].ToolCalls) != 1 || !strings.Contains(cut, "[Output truncated to fit the context window") || len(cut) >= window {
		t.Fatalf("window = %d messages (%v), last %d bytes; want the goal, a summary, the call and its result cut under the window", len(got), err, len(cut))
	}
}

// TestInfer_aRequestOverTheWindowCollapsesItAndAsksOnceMore: a request
// the provider refuses as over the context window collapses everything
// after the goal into a summary, which the step's State has, and is asked
// once more. A window of only the goal has nothing to
// collapse, and a second refusal or a summary that fails fails the step
// and keeps the window.
func TestInfer_aRequestOverTheWindowCollapsesItAndAsksOnceMore(t *testing.T) {
	t.Parallel()
	over := openaitest.Fail(http.StatusBadRequest, `{"error":{"code":"context_length_exceeded"}}`)
	for _, tc := range []struct {
		name    string
		replies [][]openaitest.Chunk
		answer  bool
		want    []string
		fail    error
	}{
		{name: "summarized", replies: [][]openaitest.Chunk{{openaitest.Text("done")}, {over}, {openaitest.Text("summary")}, {openaitest.Text("fits")}}, answer: true, want: []string{"go", "CONVERSATION SUMMARY\n────────────\nsummary"}},
		{name: "refused again", replies: [][]openaitest.Chunk{{openaitest.Text("done")}, {over}, {openaitest.Text("summary")}, {over}}, answer: true, want: []string{"go", "CONVERSATION SUMMARY\n────────────\nsummary"}, fail: model.ErrContextLength},
		{name: "only the goal", replies: [][]openaitest.Chunk{{over}}, want: []string{"go"}, fail: model.ErrContextLength},
		{name: "a summary that fails", replies: [][]openaitest.Chunk{{openaitest.Text("done")}, {over}, {openaitest.Fail(http.StatusBadRequest, `{"error":{"code":"content_filter"}}`)}}, answer: true, want: []string{"go", "done", "next"}, fail: model.ErrModelRefused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			model, _ := scripted(t, tc.replies...)
			h := harness(t, tacklr.AgentOptions{Model: model, ModelRetry: tacklr.Retry{Attempts: 1}, MaxWindowSize: 100_000}, tacklr.Turn{ID: "refit"})
			st := prompt(t, h, tacklr.State{}, "go")
			out := newStream(t).out
			if tc.answer {
				done, _, _, err := h.Infer(t.Context(), st, out)
				if err != nil {
					t.Fatal(err)
				}
				st, _ = commit(t, h, st, tacklr.CommitIn{Round: done})
				st = prompt(t, h, st, "next")
			}

			// Act
			got, st, _, err := h.Infer(t.Context(), st, out)

			// Assert
			if window := contents(st.Window); !errors.Is(err, tc.fail) || !slices.Equal(window, tc.want) {
				t.Fatalf("infer = %v with window %q, want %v and %q", err, window, tc.fail, tc.want)
			}
			if tc.fail == nil && got.Result != "fits" {
				t.Fatalf("reply %q; want the answer", got.Result)
			}
		})
	}
}
