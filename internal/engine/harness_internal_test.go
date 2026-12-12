package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// sentRequest is one model request as the provider got it: the system
// prompt is its first message.
type sentRequest struct {
	msgs  []*message.Message
	tools []string
}

// provider is a model provider on a script: request n gets the n-th reply,
// a request after the last gets "done", and each request is kept.
type provider struct {
	mu       sync.Mutex
	replies  [][]openaitest.Chunk
	requests []sentRequest
}

func (p *provider) respond(_ context.Context, msgs []*message.Message, tools []string, ch chan<- openaitest.Chunk) {
	p.mu.Lock()
	n := len(p.requests)
	p.requests = append(p.requests, sentRequest{msgs: msgs, tools: tools})
	reply := []openaitest.Chunk{openaitest.Text("done")}
	if n < len(p.replies) {
		reply = p.replies[n]
	}
	p.mu.Unlock()
	for _, c := range reply {
		ch <- c
	}
}

// sent are the requests the provider got.
func (p *provider) sent() []sentRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.requests)
}

// scripted is the real model client on a provider that answers with
// replies, in order.
func scripted(t *testing.T, replies ...[]openaitest.Chunk) (model.Model, *provider) {
	t.Helper()
	p := &provider{replies: replies}
	return openaitest.HTTPModel(t, p.respond), p
}

// counted is scripted on a provider that counts a request's tokens with
// count (nil: it cannot count). The provider also prices each response
// with count, so a script that fails its n-th count counts those too.
func counted(t *testing.T, count func([]*message.Message) (int, error), replies ...[]openaitest.Chunk) (model.Model, *provider) {
	t.Helper()
	p := &provider{replies: replies}
	return openaitest.CountedHTTPModel(t, p.respond, count), p
}

// failAfter is windowTokens for n counts, then a count that fails.
func failAfter(n int) func([]*message.Message) (int, error) {
	var mu sync.Mutex
	return func(msgs []*message.Message) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		if n == 0 {
			return 0, errors.New("count failed")
		}
		n--
		return windowTokens(msgs)
	}
}

// windowTokens counts the content length of a request's messages after
// the system prompt as its tokens, so a test sets the window in
// characters of the conversation alone.
func windowTokens(msgs []*message.Message) (int, error) {
	return openaitest.ContentTokenEstimate(msgs[min(len(msgs), 1):]), nil
}

// agent is what a harness of the tests runs: its model profile main
// (nil Model: one that answers "done"), the engine's brain (nil: none),
// the manifest its agent host registers (registrytest.Manifest of the
// host's tools, by name, when it has no agent) with secrets (with no
// providers: registrytest.Secrets), and the agent host's side of the
// streams the engine opens.
type agent struct {
	profile  modelSpec
	brain    *brain.Engine
	manifest agenthost.Manifest
	secrets  agenthost.Secrets
	host     registrytest.Tools
}

// linked is the harness of the session tn of a, its agent host
// registered with a registry, over in-memory streams, until the test
// ends.
func linked(t *testing.T, a agent, tn turn) *harness {
	t.Helper()
	tn.Root = cmp.Or(tn.Root, tn.ID)
	m := a.manifest
	if len(m.Agents) == 0 {
		m = registrytest.Manifest(slices.Sorted(maps.Keys(a.host.Tools))...)
	}
	if a.profile.Window > 0 {
		m.Models[0].Window = int(a.profile.Window)
	}
	retry := a.profile.Retry
	m.Models[0].Retry = &retry
	if a.secrets.Providers == nil {
		a.secrets.Providers = registrytest.Secrets("").Providers
	}
	reg := registry.New(registry.Config{})
	if _, err := registrytest.Register(t, reg, m, a.secrets, a.host.Serve); err != nil {
		t.Fatal(err)
	}
	if a.profile.Model == nil {
		a.profile.Model = openaitest.HTTPModel(t, func(_ context.Context, _ []*message.Message, _ []string, ch chan<- openaitest.Chunk) {
			ch <- openaitest.Text("done")
		})
	}
	r := &registered{Registration: reg.Active(), Models: map[string]model.Model{"main": a.profile.Model}, Brain: a.brain}
	h, err := r.harness(t.Context(), tn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.close)
	return h
}

// modelSpec is the model profile main an agent runs on: its model, its
// window in tokens (zero: 8192), and how its requests run again.
type modelSpec struct {
	Model  model.Model
	Window uint
	Retry  agenthost.Retry
}

// commit commits in to st, and is the next state and the brain writes it
// asks for.
func commit(t *testing.T, h *harness, st state, in commitIn) (state, []keep) {
	t.Helper()
	st, keeps, err := h.commit(t.Context(), st, in, newStream(t).out)
	if err != nil {
		t.Fatal(err)
	}
	return st, keeps
}

// prompt commits a user message of content to st.
func prompt(t *testing.T, h *harness, st state, content string) state {
	t.Helper()
	st, _ = commit(t, h, st, commitIn{Users: []*message.Message{userMsg(content)}})
	return st
}

// roundOf is the round of a model reply that asked for tcs, each call run
// by h on st.
func roundOf(t *testing.T, h *harness, st state, tcs ...message.ToolCall) *round {
	t.Helper()
	out := &round{Messages: []*message.Message{{Role: message.RoleAssistant, ToolCalls: tcs}}}
	for _, tc := range tcs {
		out.Calls = append(out.Calls, roundCall{In: callIn{Tool: tc}, Out: ran(t, h, st, callIn{Tool: tc})})
	}
	return out
}

// stream records a step's events.
type stream struct {
	mu  sync.Mutex
	evs []session.Event
}

func newStream(*testing.T) *stream { return &stream{} }

// out is the stream's emit func.
func (s *stream) out(ev session.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evs = append(s.evs, ev)
}

// events are the events the stream got.
func (s *stream) events() []session.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.evs)
}

// contents are the messages' contents, in order.
func contents(msgs []*message.Message) []string {
	var out []string
	for _, m := range msgs {
		out = append(out, m.Content)
	}
	return out
}

// containsAll reports whether s contains each of subs.
func containsAll(s string, subs ...string) bool {
	return !slices.ContainsFunc(subs, func(sub string) bool { return !strings.Contains(s, sub) })
}

// TestInfer_aModelRequestRunsAgainAsModelRetrySays: a request the model
// refused runs again after a backoff by default, and the reply of the next
// is the round's; one ModelRetry runs once fails with the refusal.
func TestInfer_aModelRequestRunsAgainAsModelRetrySays(t *testing.T) {
	t.Parallel()
	refused := openaitest.Fail(http.StatusBadRequest, `{"error":{"code":"content_filter"}}`)
	for name, tc := range map[string]struct {
		retry    agenthost.Retry
		want     error
		requests int
	}{
		"by default": {retry: agenthost.Retry{BackoffMS: 1}, requests: 2},
		"once":       {retry: agenthost.Retry{Attempts: 1}, want: model.ErrModelRefused, requests: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			model, provider := scripted(t, []openaitest.Chunk{refused}, []openaitest.Chunk{openaitest.Text("back")})
			h := linked(t, agent{profile: modelSpec{Model: model, Window: 8192, Retry: tc.retry}}, turn{ID: "retry"})
			st := prompt(t, h, state{}, "go")

			round, _, _, err := h.infer(t.Context(), st, newStream(t).out)

			if !errors.Is(err, tc.want) || len(provider.sent()) != tc.requests {
				t.Fatalf("infer %v after %d requests; want %v after %d", err, len(provider.sent()), tc.want, tc.requests)
			}
			if tc.want == nil && round.Result != "back" {
				t.Fatalf("round %+v; want the second reply's", round)
			}
		})
	}
}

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

// TestCommit_aFailedCallChangesNothingButItsUsersAlwaysAnswer: a round
// commits each done call's writes, its deletes too, and queues its jobs;
// of a call that fails it commits only the always-answer its user gave,
// and queues none of its jobs.
func TestCommit_aFailedCallChangesNothingButItsUsersAlwaysAnswer(t *testing.T) {
	t.Parallel()
	// Arrange
	h := linked(t, agent{host: registrytest.Tools{Tools: map[string]func(registrytest.Call){
		"edit": func(c registrytest.Call) {
			_ = asks(c, hookReq{agenthost.TypeStateDelete, agenthost.Key{Key: "old"}}, hookReq{agenthost.TypeJobQueue, agenthost.Key{Key: "index"}},
				hookReq{agenthost.TypeStateSet, agenthost.StateSet{Key: "new", Value: json.RawMessage(`1`)}})
			_, _ = c.End(agenthost.End{Output: "edited"})
		},
		"doomed": func(c registrytest.Call) {
			_ = asks(c, hookReq{agenthost.TypeStateSet, agenthost.StateSet{Key: "lost", Value: json.RawMessage(`1`)}}, hookReq{agenthost.TypeJobQueue, agenthost.Key{Key: "job"}})
			_, _ = c.End(agenthost.End{Error: &agenthost.Error{Kind: "failed", Text: "broke"}})
		},
	}}}, turn{ID: "s"})
	st := prompt(t, h, state{Values: map[string]json.RawMessage{"old": json.RawMessage(`1`)}}, "go")
	edits, doom := callIn{Tool: call("e", "edit", "{}")}, answered(callIn{Tool: call("d", "doomed", "{}")}, session.Answer{Option: session.AllowAlways})

	// Act
	done, _, doneErr := ranOn(t.Context(), h, recording(t), st, edits, newStream(t).out)
	failed, _, err := ranOn(t.Context(), h, recording(t), st, doom, newStream(t).out)
	next, _ := commit(t, h, st, commitIn{Round: &round{
		Messages: []*message.Message{{Role: message.RoleAssistant, ToolCalls: []message.ToolCall{edits.Tool, doom.Tool}}},
		Calls:    []roundCall{{In: edits, Out: done}, {In: doom, Out: failed}},
	}})

	// Assert
	if err != nil || doneErr != nil || text(failed) != "doomed: broke" {
		t.Fatalf("failed call %q %v (%v); want it failed", text(failed), err, doneErr)
	}
	if queued := slices.Concat(done.Queued, failed.Queued); !slices.Equal(queued, []hostapi.Job{{ID: "s/e/index", Name: "index"}}) {
		t.Fatalf("queued %+v; want only the done call's job", queued)
	}
	if !maps.EqualFunc(next.Values, map[string]json.RawMessage{"new": json.RawMessage(`1`)}, slices.Equal) || !maps.Equal(next.Permissions, map[string]session.PermissionOption{"doomed": session.AllowAlways}) {
		t.Fatalf("state %s, permissions %v; want the done call's writes and the user's answer", next.Values, next.Permissions)
	}
}

// TestCommit_anInstalledPlanFollowsTheGoalAndIsStreamed: a call's plan
// installed once its round commits is the session's plan, its document
// follows the goal in the window, and its todos stream to the
// subscribers.
func TestCommit_anInstalledPlanFollowsTheGoalAndIsStreamed(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t)
	h := linked(t, agent{profile: modelSpec{Model: model}, host: registrytest.Tools{Tools: map[string]func(registrytest.Call){"plan": setsPlan}}}, turn{ID: "create"})
	st := prompt(t, h, state{}, "goal")
	out := newStream(t)
	todos := []agenthost.Todo{{Title: "done", Status: agenthost.TodoCompleted}, {Title: "next", Status: agenthost.TodoInProgress}, {Title: "later", Status: agenthost.TodoPending}}
	r := roundOf(t, h, st, planning("p2", agenthost.EffectInstall, "CoS: ship it", todos...))

	st, _, err := h.commit(t.Context(), st, commitIn{Round: r}, out.out)

	if window := st.Window; err != nil || text(r.Calls[0].Out) != "planned" || len(window) != 2 || !isPlan(window[1]) || !strings.HasSuffix(window[1].Content, "CoS: ship it") || !slices.Equal(st.Todos, todos) {
		t.Fatalf("plan = %v %q, window %q, todos %+v; want the plan after the goal", err, text(r.Calls[0].Out), contents(window), st.Todos)
	}
	var streamed []agenthost.Todo
	for _, ev := range out.events() {
		if ev.Type == session.EventPlanUpdate {
			_ = json.Unmarshal(ev.Data, &streamed)
		}
	}
	if !slices.Equal(streamed, todos) {
		t.Fatalf("plan update = %+v, want the committed todos", streamed)
	}
}

// TestInfer_aToolThatRunsAloneIsTheModelsToCorrectInAReplyWithOtherCalls:
// a call of a tool that does not run in parallel, in a reply with other
// calls, comes back as a correction.
func TestInfer_aToolThatRunsAloneIsTheModelsToCorrectInAReplyWithOtherCalls(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Calls(planning("c1", agenthost.EffectNone, "ship"), call("l1", "look", "{}"))})
	m := registrytest.Manifest("plan", "look")
	m.Tools[0].Parallel = false
	h := linked(t, agent{profile: modelSpec{Model: model}, manifest: m}, turn{ID: "plan-alone"})
	st := prompt(t, h, state{}, "go")

	r, _, _, err := h.infer(t.Context(), st, newStream(t).out)

	if err != nil || !r.Calls[0].Out.done() || !strings.Contains(text(r.Calls[0].Out), "plan: cannot run in parallel with other calls") || r.Calls[1].Out.done() {
		t.Fatalf("round = %+v %v; want plan corrected and look left to run", r.Calls, err)
	}
}
