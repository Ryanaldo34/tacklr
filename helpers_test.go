package tacklr_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/message"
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
	replies  [][]testkit.Chunk
	requests []request
}

func (p *provider) respond(_ context.Context, msgs []*message.Message, tools []string, ch chan<- testkit.Chunk) {
	p.mu.Lock()
	n := len(p.requests)
	p.requests = append(p.requests, request{msgs: msgs, tools: tools})
	reply := []testkit.Chunk{text("done")}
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
func scripted(t *testing.T, replies ...[]testkit.Chunk) (tacklr.Model, *provider) {
	t.Helper()
	p := &provider{replies: replies}
	return testkit.HTTPModel(t, p.respond), p
}

// counted is scripted on a provider that counts a request's tokens with
// count (nil: it cannot count). The provider also prices each response
// with count, so a script that fails its n-th count counts those too.
func counted(t *testing.T, count func([]*message.Message) (int, error), replies ...[]testkit.Chunk) (tacklr.Model, *provider) {
	t.Helper()
	p := &provider{replies: replies}
	return testkit.CountedHTTPModel(t, p.respond, count), p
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
	return testkit.ContentTokenEstimate(msgs[min(len(msgs), 1):]), nil
}

func text(s string) testkit.Chunk {
	return testkit.Chunk{Type: session.EventMessage, Content: s, IsComplete: true}
}

func calls(tcs ...message.ToolCall) testkit.Chunk {
	return testkit.Chunk{Type: session.EventFunctionCall, ToolCalls: tcs, IsComplete: true}
}

func call(id, name, args string) message.ToolCall {
	return message.ToolCall{ID: id, Name: name, Arguments: args}
}

func userMsg(content string) *message.Message {
	return &message.Message{Role: message.RoleUser, Content: content}
}

// harness is the harness of one session and the session's State, which
// it threads from step to step as the engine does: Commit and Infer
// replace it, and RunCall reads it.
type harness struct {
	*tacklr.Harness
	st    tacklr.State
	brain *brain.Engine
	keeps int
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
	h, err := tacklr.NewHarness(t.Context(), opts, turn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return &harness{Harness: h, brain: opts.Brain}
}

// Commit commits in to the session's State, and makes the brain writes
// it asks for, as the engine does once the step is logged.
func (h *harness) Commit(ctx context.Context, in tacklr.CommitIn, emit func(session.Event)) error {
	var err error
	h.st, err = h.Harness.Commit(ctx, h.st, in, emit)
	return cmp.Or(err, h.keep(ctx))
}

// Infer asks the model for a reply on the session's State, and makes the
// brain writes it asks for.
func (h *harness) Infer(ctx context.Context, emit func(session.Event)) (*tacklr.Round, error) {
	r, st, err := h.Harness.Infer(ctx, h.st, emit)
	h.st = st
	return r, cmp.Or(err, h.keep(ctx))
}

// keep makes the brain writes the session's steps asked for, each keyed
// by its place among them.
func (h *harness) keep(ctx context.Context) error {
	var keeps []tacklr.Keep
	keeps, h.st = h.st.Keeps()
	for _, k := range keeps {
		h.keeps++
		k.Key = strconv.Itoa(h.keeps)
		if err := k.Save(ctx, h.brain); err != nil {
			return err
		}
	}
	return nil
}

// RunCall runs in on the session's State.
func (h *harness) RunCall(ctx context.Context, in tacklr.CallIn, emit func(session.Event)) (tacklr.CallOut, error) {
	in.State = h.st
	return h.Harness.RunCall(ctx, tacklr.Call{In: in}, emit)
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
	return c.Text()
}

// values is the session's user state, as JSON gives it back.
func values(t *testing.T, h *harness) map[string]any {
	t.Helper()
	out := map[string]any{}
	for k, raw := range h.st.Values {
		var v any
		if err := json.Unmarshal(raw, &v); err != nil {
			t.Fatal(err)
		}
		out[k] = v
	}
	return out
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
