package engine

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
)

// TestCutText_cutsOnARuneBoundaryAndSaysHowToSeeTheRest: a cut ends on
// the rune it would split, and its note says how much is kept and to run a
// narrower command for the rest.
func TestCutText_cutsOnARuneBoundaryAndSaysHowToSeeTheRest(t *testing.T) {
	t.Parallel()
	full := strings.Repeat("─", 10)

	got, kept := cutText(full, 7)

	if kept != 6 || !utf8.ValidString(got) || !strings.HasPrefix(got, "──\n\n") || !strings.Contains(got, "kept the first 6 of 30 bytes") || !strings.HasSuffix(got, "Run a narrower command or query to see the rest.]") {
		t.Fatalf("cutText = %q kept %d, want two runes and the note", got, kept)
	}
}

// isPlan reports whether m is the plan document's message.
func isPlan(m *message.Message) bool {
	return m.Role == message.RoleDeveloper && strings.HasPrefix(m.Content, "PROJECT PLAN\n")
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

// overPressure is the harness of a session with a Brain and its State: a
// planned goal and two large prompts that a 100-character follow-up
// takes past the window's pressure. The model counts with count and
// answers reply.
func overPressure(t *testing.T, count func([]*message.Message) (int, error), reply ...[]openaitest.Chunk) (*harness, state) {
	t.Helper()
	model, _ := counted(t, count, reply...)
	opts := agent{profile: modelSpec{Model: model, Window: 1000, Retry: fault.Retry{Attempts: 1}}}
	h, st := planned(t, "collapse", opts, state{Scope: brain.Scope{Namespace: storetest.Namespace(t, "org", "acme")}}, agenthost.Todo{Title: "t", Status: agenthost.TodoInProgress})
	st = prompt(t, h, st, strings.Repeat("a", 350))
	return h, prompt(t, h, st, strings.Repeat("b", 350)+" "+collapsedToken)
}

// archives reports whether keeps keep the session's messages, one of
// which has each of subs.
func archives(keeps []keep, session string, subs ...string) bool {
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

	st, keeps, err := h.commit(t.Context(), st, commitIn{Users: []*message.Message{userMsg(strings.Repeat("f", 100))}}, newStream(t).out)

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
			in := commitIn{Users: []*message.Message{userMsg(strings.Repeat("f", 100))}}

			_, _, err := h.commit(t.Context(), st, in, newStream(t).out)

			if err == nil || !strings.Contains(err.Error(), tc.fail) {
				t.Fatalf("commit = %v, want %q", err, tc.fail)
			}
		})
	}
}

// TestCommit_aPlanHandedOffKeepsTheGoalThePlanAndTheHandoff: a plan
// handed off while todos are open rebuilds the window as the goal, the
// plan with its new document, the model's handoff and a nudge to
// continue; the messages it replaces are this session's messages to save,
// with their text and their calls' results. A plan left with no effect keeps the window.
func TestCommit_aPlanHandedOffKeepsTheGoalThePlanAndTheHandoff(t *testing.T) {
	t.Parallel()
	// Arrange
	const token = "unique-retain-handoff-token"
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Text("the handoff")})
	opts := agent{profile: modelSpec{Model: model}, host: registrytest.Tools{Tools: map[string]func(registrytest.Call){
		"lookup": func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: token}) },
	}}}
	a := agenthost.Todo{Title: "A", Description: "first", Status: agenthost.TodoInProgress}
	b := agenthost.Todo{Title: "B", Status: agenthost.TodoCompleted}
	c := agenthost.Todo{Title: "C", Description: "next", Status: agenthost.TodoPending}
	h, st := planned(t, "handoff", opts, state{Scope: brain.Scope{Namespace: storetest.Namespace(t, "org", "acme")}}, a, b, c)
	parts := &message.Message{Role: message.RoleUser, ContentParts: []message.ContentPart{
		{Type: message.ContentTypeInputText, Text: "look it up"},
		{Type: message.ContentTypeInputText},
		{Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: "data:image/png;base64,AAAA"}},
	}}
	st, _ = commit(t, h, st, commitIn{Users: []*message.Message{parts}})
	st, _ = commit(t, h, st, commitIn{Round: roundOf(t, h, st, call("call-session-1", "lookup", `{"q":"x"}`))})
	a.Status, c.Status = agenthost.TodoCompleted, agenthost.TodoInProgress
	first := roundOf(t, h, st, planning("c3", agenthost.EffectHandoff, "ship", a, b, c))

	// Act
	handedOff, keeps, firstErr := h.commit(t.Context(), st, commitIn{Round: first}, newStream(t).out)
	c.Status = agenthost.TodoCompleted
	last := roundOf(t, h, handedOff, planning("c4", agenthost.EffectNone, "ship", a, b, c))
	kept, _, lastErr := h.commit(t.Context(), handedOff, commitIn{Round: last}, newStream(t).out)

	// Assert
	window := handedOff.Window
	if firstErr != nil || len(window) != 4 || window[0].Content != "goal" || !isPlan(window[1]) || !strings.HasSuffix(window[1].Content, "ship") || window[2].Content != "the handoff" || !strings.Contains(window[3].Content, "Continue executing") {
		t.Fatalf("handoff = %v, window %q; want the goal, the plan, the handoff and the nudge", firstErr, contents(window))
	}
	if !archives(keeps, "handoff", "call-session-1", token) || !archives(keeps, "handoff", "look it up") {
		t.Fatalf("keeps %+v; want the handed-off prompt and result saved", keeps)
	}
	if lastErr != nil || len(kept.Window) != 6 {
		t.Fatalf("a plan with no effect = %v, window %q; want the window kept with the round", lastErr, contents(kept.Window))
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
	thought := openaitest.Reasoning("read it all")
	p := &provider{replies: [][]openaitest.Chunk{{openaitest.Text("reading")}, {thought, openaitest.Calls(call("b1", "big", "{}"))}, {openaitest.Text("summary")}}}
	model := openaitest.CountedHTTPModel(t, p.respond, nil)
	h := linked(t, agent{profile: modelSpec{Model: model, Window: window}, host: registrytest.Tools{Tools: map[string]func(registrytest.Call){
		"big": func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: strings.Repeat("x", 2*window)}) },
	}}}, turn{ID: "uncounted"})
	st := prompt(t, h, state{}, "go")
	out := newStream(t).out
	reading, _, _, err := h.infer(t.Context(), st, out)
	if err != nil {
		t.Fatal(err)
	}
	st, _ = commit(t, h, st, commitIn{Round: reading})
	r, _, _, err := h.infer(t.Context(), st, out)
	if err != nil {
		t.Fatal(err)
	}
	r.Calls[0].Out = ran(t, h, st, r.Calls[0].In)

	// Act
	st, _, err = h.commit(t.Context(), st, commitIn{Round: r}, out)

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
			h := linked(t, agent{profile: modelSpec{Model: model, Window: 100_000, Retry: fault.Retry{Attempts: 1}}}, turn{ID: "refit"})
			st := prompt(t, h, state{}, "go")
			out := newStream(t).out
			if tc.answer {
				done, _, _, err := h.infer(t.Context(), st, out)
				if err != nil {
					t.Fatal(err)
				}
				st, _ = commit(t, h, st, commitIn{Round: done})
				st = prompt(t, h, st, "next")
			}

			// Act
			got, st, _, err := h.infer(t.Context(), st, out)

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
