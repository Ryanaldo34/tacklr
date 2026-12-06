package tacklr_test

import (
	"context"
	"encoding/json"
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

// vectors is the host's embedding provider: it embeds every text as one
// fixed vector.
type vectors struct{}

func (vectors) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i := range out {
		out[i] = []float32{1, 0}
	}
	return out, nil
}

func (vectors) Model() string { return "vector-model" }

// embedded is a Brain whose store embeds with v, one text at a time.
func embedded(t *testing.T, v vectors) *brain.Engine {
	t.Helper()
	eng, err := brain.NewEngine(brain.NewMemoryStore(brain.WithMemoryEmbedding(brain.Embedding{Embedder: v, BatchSize: 1})))
	if err != nil {
		t.Fatal(err)
	}
	return eng
}

// planned is a session whose window is a goal and its plan of todos,
// committed as the model's create_plan.
func planned(t *testing.T, id string, opts tacklr.AgentOptions, todos ...tacklr.Todo) *harness {
	t.Helper()
	h := newHarness(t, id, opts)
	prompt(t, h, "goal")
	args, _ := json.Marshal(map[string]any{"plan": "ship", "todos": todos})
	if _, err := runRound(t, h, call("plan", "create_plan", string(args))); err != nil {
		t.Fatal(err)
	}
	return h
}

// overPressure is a planned session of a Brain whose store embeds with v,
// with two large prompts that a 100-character follow-up takes past the
// window's pressure. The model counts with count and answers reply.
func overPressure(t *testing.T, count func([]*message.Message) (int, error), v vectors, reply ...[]openaitest.Chunk) *harness {
	t.Helper()
	model, _ := counted(t, count, reply...)
	opts := tacklr.AgentOptions{Model: model, ModelRetry: tacklr.Retry{Attempts: 1}, MaxWindowSize: 1000, Brain: embedded(t, v), SearchNamespace: storetest.Namespace(t, "org", "acme")}
	h := planned(t, "collapse", opts, tacklr.Todo{Title: "t"})
	prompt(t, h, strings.Repeat("a", 350))
	prompt(t, h, strings.Repeat("b", 350)+" "+collapsedToken)
	return h
}

const collapsedToken = "unique-collapsed-token"

// TestCommit_collapsesAWindowOverPressureIntoASavedSummary: a round that
// takes the window past its pressure collapses everything after the goal
// and the plan into one summary. With a Brain the collapsed messages are
// this session's saved messages: search finds them, open reads one
// exactly, and the summary says so.
func TestCommit_collapsesAWindowOverPressureIntoASavedSummary(t *testing.T) {
	t.Parallel()
	h := overPressure(t, windowTokens, vectors{}, []openaitest.Chunk{openaitest.Text("summary")})

	err := h.Commit(t.Context(), tacklr.CommitIn{Users: []*message.Message{userMsg(strings.Repeat("f", 100))}}, newStream(t).out)

	window := h.st.Window
	if err != nil || len(window) != 4 || !isPlan(window[1]) || !strings.Contains(window[2].Content, "Use the search tool") || window[3].Content != strings.Repeat("f", 100) {
		t.Fatalf("window = %q %v, want the goal, the plan, a summary that points at search, and the round", contents(window), err)
	}
	var found brain.Page
	if err := json.Unmarshal([]byte(result(t, h, call("s1", "search", `{"query":"`+collapsedToken+`"}`))), &found); err != nil {
		t.Fatal(err)
	}
	hits := slices.Collect(found.Results.Objects())
	if len(hits) == 0 || hits[0].Kind != brain.KindSessionMessage {
		t.Fatalf("search the collapsed history = %+v, want its saved message first", hits)
	}
	if opened := result(t, h, call("o1", "open", `{"ref":"`+hits[0].ID.String()+`"}`)); !strings.Contains(opened, collapsedToken) {
		t.Fatalf("open the saved message = %s, want it exactly", opened)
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
			h := overPressure(t, tc.count, vectors{}, []openaitest.Chunk{tc.reply})
			in := tacklr.CommitIn{Users: []*message.Message{userMsg(strings.Repeat("f", 100))}}

			err := h.Commit(t.Context(), in, newStream(t).out)

			if err == nil || !strings.Contains(err.Error(), tc.fail) {
				t.Fatalf("commit = %v, want %q", err, tc.fail)
			}
		})
	}
}

// TestCompleteTodo_handsOffTheRestOfThePlan: completing a todo while
// others are open rebuilds the window as the goal, the plan, the model's
// handoff and a nudge to continue; the messages it replaces are this
// session's saved messages, which search finds. Completing the last open
// todo keeps the window.
func TestCompleteTodo_handsOffTheRestOfThePlan(t *testing.T) {
	t.Parallel()
	const token = "unique-retain-handoff-token"
	eng, err := brain.NewEngine(brain.NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	ns := storetest.Namespace(t, "org", "acme")
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Text("the handoff")})
	lookup := tacklr.NewTool(tacklr.ToolConfig{Name: "lookup", Handler: func(context.Context) (string, error) { return token, nil }})
	opts := tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Brain: eng, SearchNamespace: ns, Tools: []*tacklr.Tool{lookup}}
	h := newHarness(t, "handoff", opts)
	prompt(t, h, "goal")
	args, _ := json.Marshal(map[string]any{"plan": "ship", "todos": []tacklr.Todo{
		{Title: "A", Description: "first"}, {Title: "B", Status: tacklr.TodoStatusCompleted}, {Title: "C", Description: "next"},
	}})
	if _, err := runRound(t, h, call("plan", "create_plan", string(args))); err != nil {
		t.Fatal(err)
	}
	parts := &message.Message{Role: message.RoleUser, ContentParts: []message.ContentPart{
		{Type: message.ContentTypeInputText, Text: "look it up"},
		{Type: message.ContentTypeInputText},
		{Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: "data:image/png;base64,AAAA"}},
	}}
	if err := h.Commit(t.Context(), tacklr.CommitIn{Users: []*message.Message{parts}}, newStream(t).out); err != nil {
		t.Fatal(err)
	}
	if _, err := runRound(t, h, call("call-session-1", "lookup", `{"q":"x"}`)); err != nil {
		t.Fatal(err)
	}

	first, firstErr := runRound(t, h, call("c3", "complete_todo", `{"title":"A"}`))
	handedOff := h.st.Window
	last, lastErr := runRound(t, h, call("c4", "complete_todo", `{"title":"C"}`))

	if firstErr != nil || !strings.Contains(text(first.Calls[0].Out), `now starting "C"`) || len(handedOff) != 4 ||
		handedOff[0].Content != "goal" || !isPlan(handedOff[1]) || handedOff[2].Content != "the handoff" || !strings.Contains(handedOff[3].Content, "Continue executing") {
		t.Fatalf("handoff = %v %q, window %q; want the goal, the plan, the handoff and the nudge", firstErr, text(first.Calls[0].Out), contents(handedOff))
	}
	if window := h.st.Window; lastErr != nil || !strings.Contains(text(last.Calls[0].Out), "All todos completed") || len(window) != 6 {
		t.Fatalf("complete the last todo = %v %q, window %q; want the window kept with the round", lastErr, text(last.Calls[0].Out), contents(window))
	}
	scope := brain.Scope{Namespace: ns, SessionID: "handoff"}
	page, _, err := eng.Search(t.Context(), scope, brain.SearchRequest{Query: token, Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	hits := slices.Collect(page.Results.Objects())
	if len(hits) != 1 || hits[0].Kind != brain.KindSessionMessage {
		t.Fatalf("search the handed-off history = %+v, want its saved result", hits)
	}
	saved, err := eng.Get(t.Context(), scope, hits[0].ID)
	if err != nil || !containsAll(saved.Content, "call-session-1", token) {
		t.Fatalf("saved message = %s %v, want the call's result", saved.Content, err)
	}
	page, _, err = eng.Search(t.Context(), scope, brain.SearchRequest{Query: "look it up"})
	if err != nil || len(slices.Collect(page.Results.Objects())) == 0 {
		t.Fatalf("search the prompt's text = %v, want it saved", err)
	}
}

// TestHandoff_fallsBackToThePlanWhenTheModelGivesNoHandoff: a handoff
// request that fails installs a handoff written from the plan.
func TestHandoff_fallsBackToThePlanWhenTheModelGivesNoHandoff(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Fail(http.StatusBadGateway, "handoff stream failed")})
	h := planned(t, "fallback", tacklr.AgentOptions{Model: model, ModelRetry: tacklr.Retry{Attempts: 1}, MaxWindowSize: 8192}, tacklr.Todo{Title: "First"}, tacklr.Todo{Title: "Ship", Description: "finish"})

	_, err := runRound(t, h, call("c1", "complete_todo", `{"title":"First"}`))

	if window := h.st.Window; err != nil || len(window) != 4 || !strings.Contains(window[2].Content, "[in_progress] Ship: finish") {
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
	h := newHarness(t, "uncounted", tacklr.AgentOptions{Model: model, MaxWindowSize: window, Tools: []*tacklr.Tool{big}})
	prompt(t, h, "go")
	out := newStream(t).out
	reading, err := h.Infer(t.Context(), out)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Commit(t.Context(), tacklr.CommitIn{Round: reading}, out); err != nil {
		t.Fatal(err)
	}

	// Act
	big1, err := h.Infer(t.Context(), out)
	if err != nil {
		t.Fatal(err)
	}
	r := big1
	if r.Calls[0].Out, err = h.RunCall(t.Context(), r.Calls[0].In, out); err != nil {
		t.Fatal(err)
	}
	err = h.Commit(t.Context(), tacklr.CommitIn{Round: r}, out)

	// Assert
	got := h.st.Window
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
			h := newHarness(t, "refit", tacklr.AgentOptions{Model: model, ModelRetry: tacklr.Retry{Attempts: 1}, MaxWindowSize: 100_000})
			prompt(t, h, "go")
			out := newStream(t).out
			if tc.answer {
				done, err := h.Infer(t.Context(), out)
				if err != nil {
					t.Fatal(err)
				}
				if err := h.Commit(t.Context(), tacklr.CommitIn{Round: done}, out); err != nil {
					t.Fatal(err)
				}
				prompt(t, h, "next")
			}

			// Act
			got, err := h.Infer(t.Context(), out)

			// Assert
			if window := contents(h.st.Window); !errors.Is(err, tc.fail) || !slices.Equal(window, tc.want) {
				t.Fatalf("infer = %v with window %q, want %v and %q", err, window, tc.fail, tc.want)
			}
			if tc.fail == nil && got.Result != "fits" {
				t.Fatalf("reply %q; want the answer", got.Result)
			}
		})
	}
}
