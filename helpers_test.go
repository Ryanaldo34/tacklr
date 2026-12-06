package tacklr_test

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/openai"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
)

// request is one model request as the provider got it: the system prompt
// is its first message.
type request struct {
	msgs  []*message.Message
	tools []string
}

// provider is a model provider on a script: request n gets the n-th reply,
// a request after the last gets "done", and each request is kept.
type provider struct {
	mu       sync.Mutex
	replies  [][]openaitest.Chunk
	requests []request
}

func (p *provider) respond(_ context.Context, msgs []*message.Message, tools []string, ch chan<- openaitest.Chunk) {
	p.mu.Lock()
	n := len(p.requests)
	p.requests = append(p.requests, request{msgs: msgs, tools: tools})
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
func (p *provider) sent() []request {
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

func call(id, name, args string) message.ToolCall {
	return message.ToolCall{ID: id, Name: name, Arguments: args}
}

func userMsg(content string) *message.Message {
	return &message.Message{Role: message.RoleUser, Content: content}
}

// harness is the harness of one session and the session's State, which
// it threads from step to step as the engine does: Commit and Infer
// replace it and make the brain writes they ask for, and RunCall reads it.
type harness struct {
	*tacklr.Harness
	agent *tacklr.Agent
	st    tacklr.State
}

// newHarness builds the harness of session id from opts, on an empty State.
func newHarness(t *testing.T, id string, opts tacklr.AgentOptions) *harness {
	t.Helper()
	return harnessFor(t, opts, tacklr.Turn{ID: id})
}

// harnessFor builds the harness of turn's session from opts, on an empty
// State.
func harnessFor(t *testing.T, opts tacklr.AgentOptions, turn tacklr.Turn) *harness {
	t.Helper()
	a, err := tacklr.NewAgent(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	h, err := a.Harness(t.Context(), turn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return &harness{Harness: h, agent: a}
}

// Commit commits in to the session's State, and makes the brain writes
// it asks for, as the engine does once the step is logged.
func (h *harness) Commit(ctx context.Context, in tacklr.CommitIn, emit func(session.Event)) error {
	st, keeps, err := h.Harness.Commit(ctx, h.st, in, emit)
	h.st = st
	return cmp.Or(err, h.save(ctx, keeps))
}

// Infer asks the model for a reply on the session's State, and makes the
// brain writes it asks for.
func (h *harness) Infer(ctx context.Context, emit func(session.Event)) (*tacklr.Round, error) {
	r, st, keeps, err := h.Harness.Infer(ctx, h.st, emit)
	h.st = st
	return r, cmp.Or(err, h.save(ctx, keeps))
}

// save makes the brain writes keeps.
func (h *harness) save(ctx context.Context, keeps []tacklr.Keep) error {
	for _, k := range keeps {
		if err := h.agent.Save(ctx, k); err != nil {
			return err
		}
	}
	return nil
}

// RunCall runs in on the session's State, with no bindings.
func (h *harness) RunCall(ctx context.Context, in tacklr.CallIn, emit func(session.Event)) (tacklr.CallOut, error) {
	out, _, err := h.Harness.RunCall(ctx, h.st, nil, in, tacklr.Effects{}, emit)
	return out, err
}

// runner is the ToolRunner of session "s" with tools, outside the
// planning lock: a specialist's session.
func runner(t *testing.T, tools ...*tacklr.Tool) *tacklr.ToolRunner {
	t.Helper()
	r := tacklr.NewToolRunner(tacklr.Turn{ID: "s", Specialist: "test"}, "test", tools)
	t.Cleanup(r.Close)
	return r
}

// built is the harness of turn's session of an agent of opts on a model
// that is never asked, for tests of the tools the agent adds.
func built(t *testing.T, opts tacklr.AgentOptions, turn tacklr.Turn) *tacklr.Harness {
	t.Helper()
	opts.Model = openai.New(nil).WithModel("o3")
	h, err := tacklr.NewHarness(t.Context(), opts, turn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return h
}

// run runs the call in on r with st, no bindings and no recorded side
// effects, and is its outcome.
func run(t *testing.T, r *tacklr.ToolRunner, st tacklr.State, in tacklr.CallIn) tacklr.CallOut {
	t.Helper()
	out, _, err := r.RunCall(t.Context(), st, nil, in, tacklr.Effects{}, func(session.Event) {})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// text is the result text of a done call, else empty.
func text(out tacklr.CallOut) string {
	if out.Result == nil {
		return ""
	}
	return out.Result.Content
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

// prompt commits a user message.
func prompt(t *testing.T, h *harness, content string) {
	t.Helper()
	if err := h.Commit(t.Context(), tacklr.CommitIn{Users: []*message.Message{userMsg(content)}}, newStream(t).out); err != nil {
		t.Fatal(err)
	}
}

// round is the round of a model reply that asked for tcs.
func round(tcs ...message.ToolCall) *tacklr.Round {
	r := &tacklr.Round{Messages: []*message.Message{{Role: message.RoleAssistant, ToolCalls: tcs}}}
	for _, tc := range tcs {
		r.Calls = append(r.Calls, tacklr.Call{In: tacklr.CallIn{Tool: tc}})
	}
	return r
}

// runRound runs tcs as the round of one reply on h, as a runtime does:
// each call's Tool step, then the round's Commit. It returns the round and
// the Commit's error.
func runRound(t *testing.T, h *harness, tcs ...message.ToolCall) (*tacklr.Round, error) {
	t.Helper()
	out := newStream(t).out
	r := round(tcs...)
	for i := range r.Calls {
		c, err := h.RunCall(t.Context(), r.Calls[i].In, out)
		if err != nil {
			t.Fatal(err)
		}
		r.Calls[i].Out = c
	}
	return r, h.Commit(t.Context(), tacklr.CommitIn{Round: r}, out)
}

// result is the result text of one run of tc on h. Nothing commits.
func result(t *testing.T, h *harness, tc message.ToolCall) string {
	t.Helper()
	c, err := h.RunCall(t.Context(), tacklr.CallIn{Tool: tc}, newStream(t).out)
	if err != nil {
		t.Fatal(err)
	}
	return text(c)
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

// isPlan reports whether m is the plan document's message.
func isPlan(m *message.Message) bool {
	return m.Role == message.RoleDeveloper && strings.HasPrefix(m.Content, "PROJECT PLAN\n")
}
