package engine

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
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
	m := a.manifest
	if len(m.Agents) == 0 {
		m = registrytest.Manifest(slices.Sorted(maps.Keys(a.host.Tools))...)
	}
	if a.profile.Window > 0 {
		m.Models[0].Window = int(a.profile.Window)
	}
	retry := agenthost.RetryOf(a.profile.Retry)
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
	Retry  fault.Retry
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

// runner is the harness of session "s" whose agent host runs tools, by
// name, and which runs no step.
func runner(t *testing.T, tools map[string]func(registrytest.Call)) *harness {
	t.Helper()
	return linked(t, agent{host: registrytest.Tools{Tools: tools}}, turn{ID: "s"})
}

// recording is session s, on a memory ledger, which logs and keeps the
// records of its calls' and jobs' side effects.
func recording(t *testing.T) *sess {
	t.Helper()
	L := memory.New()
	if _, err := L.Append(t.Context(), ledger.Write{ID: "s", Create: &ledger.Session{Root: "s"}}); err != nil {
		t.Fatal(err)
	}
	return &sess{e: &Engine{cfg: Config{Ledger: L}, ctx: t.Context()}, id: "s", records: effectRecords{}}
}

// ranOn runs the call in on h with st, in ctx, on session s, which keeps
// the records of its side effects, and is its outcome and its agent host
// stream.
func ranOn(ctx context.Context, h *harness, s *sess, st state, in callIn, emit func(session.Event)) (callOut, *callStream, error) {
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	return h.runCall(ctx, s, stop, st, nil, in, emit)
}

// ran runs the call in on h with st, no bindings and a session of its
// own, and is its outcome.
func ran(t *testing.T, h *harness, st state, in callIn) callOut {
	t.Helper()
	out, _, err := ranOn(t.Context(), h, recording(t), st, in, func(session.Event) {})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// result is the result text of one run of tc by h on st.
func result(t *testing.T, h *harness, st state, tc message.ToolCall) string {
	t.Helper()
	return text(ran(t, h, st, callIn{Tool: tc}))
}

// text is the result text of a done call, else empty.
func text(out callOut) string {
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
