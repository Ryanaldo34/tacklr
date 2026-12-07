package tacklr_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/model"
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

// agent is what a harness of the tests runs: its model profile, its tools,
// in process, and the scope of its turn, where the messages that leave
// its window are kept (empty: none).
type agent struct {
	profile tacklr.Profile
	tools   []*tacklr.Tool
	scope   brain.Scope
}

// harness is the harness of turn's session of a, which closes with the
// test.
func harness(t *testing.T, a agent, turn tacklr.Turn) *tacklr.Harness {
	t.Helper()
	h := tacklr.NewHarness(tacklr.NewToolRunner(turn, "test", a.tools), a.profile)
	t.Cleanup(h.Close)
	return h
}

// commit commits in to st, and is the next State and the brain writes it
// asks for.
func commit(t *testing.T, h *tacklr.Harness, st tacklr.State, in tacklr.CommitIn) (tacklr.State, []tacklr.Keep) {
	t.Helper()
	st, keeps, err := h.Commit(t.Context(), st, in, newStream(t).out)
	if err != nil {
		t.Fatal(err)
	}
	return st, keeps
}

// prompt commits a user message of content to st.
func prompt(t *testing.T, h *tacklr.Harness, st tacklr.State, content string) tacklr.State {
	t.Helper()
	st, _ = commit(t, h, st, tacklr.CommitIn{Users: []*message.Message{userMsg(content)}})
	return st
}

// round is the round of a model reply that asked for tcs, each call run
// by r on st.
func round(t *testing.T, r *tacklr.ToolRunner, st tacklr.State, tcs ...message.ToolCall) *tacklr.Round {
	t.Helper()
	out := &tacklr.Round{Messages: []*message.Message{{Role: message.RoleAssistant, ToolCalls: tcs}}}
	for _, tc := range tcs {
		out.Calls = append(out.Calls, tacklr.Call{In: tacklr.CallIn{Tool: tc}, Out: run(t, r, st, tacklr.CallIn{Tool: tc})})
	}
	return out
}

// runner is the ToolRunner of session "s" with tools.
func runner(t *testing.T, tools ...*tacklr.Tool) *tacklr.ToolRunner {
	t.Helper()
	return tacklr.NewToolRunner(tacklr.Turn{ID: "s", Specialist: "test"}, "test", tools)
}

// effectLog is the side effects a session's log keeps, by key: Record
// keeps each one, and a rerun reads them back. fail makes Record fail.
type effectLog struct {
	mu       sync.Mutex
	recorded map[string]tacklr.Effect
	fail     error
}

// effects are the log's records and its Record.
func (l *effectLog) effects() tacklr.Effects {
	l.mu.Lock()
	defer l.mu.Unlock()
	return tacklr.Effects{Recorded: maps.Clone(l.recorded), Record: func(_ context.Context, e tacklr.Effect) error {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.fail != nil {
			return l.fail
		}
		l.recorded = tacklr.KeepEffect(l.recorded, e)
		return nil
	}}
}

// run runs the call in on r with st, no bindings and a log of its own,
// and is its outcome.
func run(t *testing.T, r *tacklr.ToolRunner, st tacklr.State, in tacklr.CallIn) tacklr.CallOut {
	t.Helper()
	out, _, err := r.RunCall(t.Context(), st, nil, in, (&effectLog{}).effects(), func(session.Event) {})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// result is the result text of one run of tc by r on st.
func result(t *testing.T, r *tacklr.ToolRunner, st tacklr.State, tc message.ToolCall) string {
	t.Helper()
	return text(run(t, r, st, tacklr.CallIn{Tool: tc}))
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
