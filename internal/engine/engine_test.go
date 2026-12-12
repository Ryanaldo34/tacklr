package engine_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/session"
)

// start is an engine of cfg, whose retries wait milliseconds unless cfg
// says, that shuts down with the test.
func start(t *testing.T, cfg engine.Config) *engine.Engine {
	t.Helper()
	cfg.Backoff = cmp.Or(cfg.Backoff, 5*time.Millisecond)
	e, err := engine.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return e
}

// errRefused is the error of a ledger call a test's ledger refuses.
var errRefused = errors.New("refused")

// refusing is a memory ledger that refuses, with errRefused, each append
// with an entry that refused holds for, given the entry's session.
func refusing(refused func(id session.ID, e ledger.Entry) bool) *memory.Store {
	s := memory.New()
	s.Fault = func(_ string, _ session.ID, writes []ledger.Write) error {
		for _, w := range writes {
			if slices.ContainsFunc(w.Entries, func(e ledger.Entry) bool { return refused(w.ID, e) }) {
				return errRefused
			}
		}
		return nil
	}
	return s
}

// waiter is a tool whose first run waits until release closes; every later
// run ends at once. started closes when the first begins.
type waiter struct {
	name             string
	runs             atomic.Int32
	started, release chan struct{}
}

func newWaiter(name string) *waiter {
	return &waiter{name: name, started: make(chan struct{}), release: make(chan struct{})}
}

// run is the waiter's tool in the agent host: it ends each call with its
// name and ok.
func (w *waiter) run(c registrytest.Call) {
	if w.runs.Add(1) == 1 {
		close(w.started)
		<-w.release
	}
	_, _ = c.End(agenthost.End{Output: w.name + "-ok"})
}

// caller is a model that calls tool on "go", answers "done: " and the
// results once it has them, and "hi" to anything else. requests counts its
// requests.
func caller(t *testing.T, tool string, requests *atomic.Int32) string {
	t.Helper()
	return openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		requests.Add(1)
		switch last := openaitest.LastMessage(msgs); {
		case last.Role == message.RoleTool:
			return openaitest.Text("done: " + strings.Join(openaitest.ToolResults(msgs), ", "))
		case last.Content == "go":
			return openaitest.Calls(openaitest.Call("c1", tool, `{}`))
		}
		return openaitest.Text("hi")
	})
}

// TestEngine_aSessionStoppedMidStepGoesOnFromItsLog: an engine that stops
// while a reply's calls run logs nothing for the call still running, but
// keeps the side effect it ran. A new engine at the same address takes the
// session back from the log: the model request and the call that ended
// are not run again, the call that did not end runs again from the top,
// its side effect returning its logged value, and the turn ends with both
// results.
func TestEngine_aSessionStoppedMidStepGoesOnFromItsLog(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests, fastRuns, charges atomic.Int32
	paying := make(chan struct{})
	tools := func(holds bool) map[string]func(registrytest.Call) {
		return map[string]func(registrytest.Call){
			"fast": func(c registrytest.Call) {
				fastRuns.Add(1)
				_, _ = c.End(agenthost.End{Output: "fast-ok"})
			},
			"pay": func(c registrytest.Call) {
				receipt, err := effect(c, "", "charge", func() int32 { return charges.Add(1) })
				if err == nil && holds {
					close(paying)
					untilReset(c)
					return
				}
				_, _ = c.End(agenthost.End{Output: fmt.Sprintf("receipt %d", receipt)})
			},
		}
	}
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		requests.Add(1)
		if results := openaitest.ToolResults(msgs); len(results) > 0 {
			return openaitest.Text("done: " + strings.Join(results, ", "))
		}
		return openaitest.Calls(openaitest.Call("f1", "fast", `{}`), openaitest.Call("p1", "pay", `{}`))
	})
	L := memory.New()
	first, _ := hostedWith(t, engine.Config{Ledger: L}, model, registrytest.Manifest("fast", "pay"), registrytest.Tools{Tools: tools(true)})
	ctx := t.Context()
	id := create(t, first, session.Create{})
	sub := subscribe(t, first, id)
	if err := first.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-paying
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventToolResult && ev.Content == "fast-ok" })
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	// Act
	second, _ := hostedWith(t, engine.Config{Ledger: L}, model, registrytest.Manifest("fast", "pay"), registrytest.Tools{Tools: tools(false)})
	resumed := subscribe(t, second, id)
	recoverErr := second.Recover(ctx)
	end := last(untilEnd(t, resumed))
	st, stErr := second.Status(ctx, id)

	// Assert
	if recoverErr != nil || end.Type != session.EventComplete || stErr != nil || st.Result != "done: fast-ok, receipt 1" {
		t.Fatalf("recover %v, end %+v, status %+v %v; want the turn ended with both results", recoverErr, end, st, stErr)
	}
	if requests.Load() != 2 || fastRuns.Load() != 1 || charges.Load() != 1 {
		t.Fatalf("%d model requests, fast ran %d times, charged %d; want 2, 1 and 1", requests.Load(), fastRuns.Load(), charges.Load())
	}
}

// until reads sub until an event done holds for, and returns it.
func until(t *testing.T, sub *engine.Subscription, done func(session.Event) bool) session.Event {
	t.Helper()
	for ev := range sub.Events() {
		if done(ev) {
			return ev
		}
	}
	t.Fatalf("subscription closed: %v", sub.Err())
	return session.Event{}
}

// TestEngine_aCancelInItsLogStopsTheStepItsSessionGoesOnWith: a session
// that stopped mid-step and is delivered a cancel goes on cancelled: the
// step it runs again sees the cancel in its mailbox and stops at once, and
// its turn fails as cancelled without asking the model again.
func TestEngine_aCancelInItsLogStopsTheStepItsSessionGoesOnWith(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests atomic.Int32
	started := make(chan struct{})
	slow := registrytest.Tools{Tools: map[string]func(registrytest.Call){"slow": func(c registrytest.Call) {
		close(started)
		untilReset(c)
	}}}
	L := memory.New()
	first, _ := hostedWith(t, engine.Config{Ledger: L}, caller(t, "slow", &requests), registrytest.Manifest("slow"), slow)
	ctx := t.Context()
	id := create(t, first, session.Create{})
	if err := first.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	// Act
	second, _ := hostedWith(t, engine.Config{Ledger: L}, caller(t, "slow", &requests), registrytest.Manifest("slow"), slow)
	cancelErr := second.Interrupt(ctx, id, session.Interrupt{Cancel: true})
	sub, err := second.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	end := last(untilEnd(t, sub))

	// Assert
	if cancelErr != nil || failKind(end) != session.FailCancelled || requests.Load() != 1 {
		t.Fatalf("cancel %v, end %+v, %d model requests; want the turn cancelled after its one request", cancelErr, end, requests.Load())
	}
}

// failKind is the kind of ev's failure, or empty.
func failKind(ev session.Event) session.FailKind {
	if ev.Failure == nil {
		return ""
	}
	return ev.Failure.Kind
}

// recorded holds every span the tests end, through the standard SDK
// provider and the W3C propagator a host installs, which are set once,
// before they run.
var recorded = tracetest.NewSpanRecorder()

// logs holds every record the tests log through the default logger, which
// TestMain sets once, as text.
var logs = &logbook{}

// logbook is a log's text, and the waits for a line that holds a text.
type logbook struct {
	mu    sync.Mutex
	text  strings.Builder
	waits map[string]chan struct{}
}

// Write adds a record's line, and ends the waits for a text it holds.
func (l *logbook) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.text.Write(p)
	for text, seen := range l.waits {
		if strings.Contains(string(p), text) {
			close(seen)
			delete(l.waits, text)
		}
	}
	return len(p), nil
}

// logged is closed once a line that holds text is logged.
func (l *logbook) logged(text string) <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	seen := make(chan struct{})
	if strings.Contains(l.text.String(), text) {
		close(seen)
		return seen
	}
	if l.waits == nil {
		l.waits = map[string]chan struct{}{}
	}
	if w, ok := l.waits[text]; ok {
		return w
	}
	l.waits[text] = seen
	return seen
}

// String is everything logged.
func (l *logbook) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.MultiWriter(os.Stderr, logs), nil)))
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorded)))
	sandboxtest.Main(m)
}

// engineOf is an engine whose agent host's agent runs on the provider at
// the URL provider with tools, by name.
func engineOf(t *testing.T, provider string, tools map[string]func(registrytest.Call)) *engine.Engine {
	t.Helper()
	e, _ := hosted(t, provider, registrytest.Manifest(slices.Sorted(maps.Keys(tools))...), registrytest.Tools{Tools: tools})
	return e
}

func create(t *testing.T, e *engine.Engine, req session.Create) session.ID {
	t.Helper()
	id, err := e.CreateSession(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// subscribe follows the session from its head.
func subscribe(t *testing.T, e *engine.Engine, id session.ID) *engine.Subscription {
	t.Helper()
	head, err := e.Head(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := e.Subscribe(t.Context(), id, head)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)
	return sub
}

// turn subscribes from the session's head, sends wake, and returns the
// events until the turn ends.
func turn(t *testing.T, e *engine.Engine, id session.ID, wake func() error) []session.Event {
	t.Helper()
	sub := subscribe(t, e, id)
	if err := wake(); err != nil {
		t.Fatal(err)
	}
	return untilEnd(t, sub)
}

// prompt is a turn of the prompt text.
func prompt(t *testing.T, e *engine.Engine, id session.ID, text string) []session.Event {
	t.Helper()
	return turn(t, e, id, func() error { return e.Prompt(t.Context(), id, session.Prompt{Text: text}) })
}

// untilEnd reads sub until the turn completes, parks or fails, and returns
// every event it read.
func untilEnd(t *testing.T, sub *engine.Subscription) []session.Event {
	t.Helper()
	var got []session.Event
	until(t, sub, func(ev session.Event) bool {
		got = append(got, ev)
		return ev.Type == session.EventComplete || ev.Type == session.EventAsk || ev.Type == session.EventError
	})
	return got
}

func last(evs []session.Event) session.Event {
	if len(evs) == 0 {
		return session.Event{}
	}
	return evs[len(evs)-1]
}

// results are the contents of the tool results in evs, in order.
func results(evs []session.Event) []string {
	var out []string
	for _, ev := range evs {
		if ev.Type == session.EventToolResult {
			out = append(out, ev.Content)
		}
	}
	return out
}

// errorOf is err as an end carries it; nil for none.
func errorOf(err error) *agenthost.Error {
	if err == nil {
		return nil
	}
	return agenthost.ErrorOf(err)
}

// TestEngine_refusesABadRequest: MCP servers that share a name, one that
// is not valid, state with an empty key or that JSON cannot hold, an answer to no ask,
// and a renewal that names no credential are invalid; a session of an
// agent or a specialist its agent host does not have is not found.
func TestEngine_refusesABadRequest(t *testing.T) {
	t.Parallel()
	// Arrange
	e := engineOf(t, openaitest.ScriptedURL(t, nil), nil)
	ctx := t.Context()
	id := create(t, e, session.Create{})
	server := session.MCPServer{Name: "remote", Type: session.MCPHTTP, URL: "http://127.0.0.1:1/mcp"}

	// Act
	_, nobody := e.CreateSession(ctx, session.Create{Specialist: "nobody"})
	_, billing := e.CreateSession(ctx, session.Create{Agent: "billing"})
	invalid := map[string]error{
		"a prompt's MCP servers":        e.Prompt(ctx, id, session.Prompt{Text: "x", MCPServers: []session.MCPServer{server, server}}),
		"a prompt's server with no URL": e.Prompt(ctx, id, session.Prompt{Text: "x", MCPServers: []session.MCPServer{{Name: "bare", Type: session.MCPHTTP}}}),
		"a prompt's state with no key":  e.Prompt(ctx, id, session.Prompt{Text: "x", State: map[string]any{"": 1}}),
		"a resume's bad state":          e.Resume(ctx, id, session.Resume{State: map[string]any{"f": func() {}}}),
		"an answer to no ask":           e.Resume(ctx, id, session.Resume{CallID: "nope", Answer: session.Answer{Text: "x"}}),
		"a renewal naming nothing":      e.Renewed(ctx, id),
	}

	// Assert
	for name, err := range invalid {
		if !errors.Is(err, fault.ErrInvalid) {
			t.Errorf("%s: %v; want invalid", name, err)
		}
	}
	if !errors.Is(nobody, fault.ErrNotFound) || !errors.Is(billing, fault.ErrNotFound) || !strings.Contains(billing.Error(), "agent billing is not in agent host acme") {
		t.Fatalf("a create of an unknown specialist %v, of an unknown agent %v; want both not found", nobody, billing)
	}
}

// hosted is an engine over a memory ledger whose registry the test's
// agent host registered m with, its model profile main on the provider
// at the URL provider, the agent host serving the streams the engine
// opens with host.
func hosted(t *testing.T, provider string, m agenthost.Manifest, host registrytest.Tools) (*engine.Engine, *registry.Server) {
	t.Helper()
	return hostedWith(t, engine.Config{}, provider, m, host)
}

// hostedWith is hosted over cfg's ledger or a memory one, at cfg's
// address or proc.
func hostedWith(t *testing.T, cfg engine.Config, provider string, m agenthost.Manifest, host registrytest.Tools) (*engine.Engine, *registry.Server) {
	t.Helper()
	return registered(t, cfg, m, registrytest.Secrets(provider), host)
}

// TestNew_refusesAConfigWithoutALedgerARegistryOrAnAddress: an engine
// needs a ledger, a registry for its agent hosts, and its own address.
func TestNew_refusesAConfigWithoutALedgerARegistryOrAnAddress(t *testing.T) {
	t.Parallel()
	full := engine.Config{Ledger: memory.New(), Registry: registry.New(registry.Config{}), Addr: "proc"}
	for name, cfg := range map[string]engine.Config{
		"no ledger":   {Registry: full.Registry, Addr: full.Addr},
		"no registry": {Ledger: full.Ledger, Addr: full.Addr},
		"no address":  {Ledger: full.Ledger, Registry: full.Registry},
	} {
		if _, err := engine.New(cfg); err == nil {
			t.Errorf("an engine with %s was made", name)
		}
	}
}

// TestEngine_deleteErasesAClosedTree: closing a session closes the sessions
// created under it. A closed session is not found, by its engine and by
// another one that reads its log, takes no prompt, and closes again
// without an error. Deleting its tree erases it and the sessions created
// under it, and ends their subscribers. An unknown session, or parent, is
// not found.
func TestEngine_deleteErasesAClosedTree(t *testing.T) {
	t.Parallel()
	// Arrange
	cfg := engine.Config{Ledger: memory.New(), Addr: "proc-a"}
	e, reg := hostedWith(t, cfg, openaitest.ScriptedURL(t, func([]*message.Message) openaitest.Chunk { return openaitest.Text("hi") }), registrytest.Manifest(), registrytest.Tools{})
	ctx := t.Context()
	root, err := e.CreateSession(ctx, session.Create{})
	if err != nil {
		t.Fatal(err)
	}
	child, err := e.CreateSession(ctx, session.Create{Parent: root})
	if err != nil {
		t.Fatal(err)
	}
	sub, childSub := subscribe(t, e, root), subscribe(t, e, child)
	if err := e.Close(ctx, root); err != nil {
		t.Fatal(err)
	}
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventEnded })
	until(t, childSub, func(ev session.Event) bool { return ev.Type == session.EventEnded })
	_, closed := e.Status(ctx, root)
	promptErr := e.Prompt(ctx, root, session.Prompt{Text: "more"})
	again := e.Close(ctx, root)
	cfg.Addr, cfg.Registry = "proc-b", reg
	other := start(t, cfg)
	_, read := other.Status(ctx, root)

	// Act
	deleteErr := e.Delete(ctx, root)
	for range sub.Events() {
	}
	for range childSub.Events() {
	}
	_, childErr := other.Status(ctx, child)
	_, orphan := e.CreateSession(ctx, session.Create{Parent: "nope"})
	_, subscribe := e.Subscribe(ctx, "nope", 0)
	_, jobs := e.Jobs(ctx, "nope")
	_, status := e.Status(ctx, "nope")
	unknown := map[string]error{
		"a close": e.Close(ctx, "nope"), "a renewal": e.Renewed(ctx, "nope", "crm"), "a prompt": e.Prompt(ctx, "nope", session.Prompt{Text: "hi"}),
		"a status": status, "a subscribe": subscribe, "its jobs": jobs, "a child of it": orphan,
	}

	// Assert
	if !errors.Is(closed, ledger.ErrNotFound) || !errors.Is(read, ledger.ErrNotFound) || !errors.Is(promptErr, ledger.ErrNotFound) || again != nil {
		t.Fatalf("the closed session %v, read by another engine %v, a prompt %v, a second close %v; want not found thrice, and the close safe to repeat", closed, read, promptErr, again)
	}
	if deleteErr != nil || !errors.Is(sub.Err(), ledger.ErrNotFound) || !errors.Is(childSub.Err(), ledger.ErrNotFound) || !errors.Is(childErr, ledger.ErrNotFound) {
		t.Fatalf("delete %v, its subscribers %v and %v, then its child %v; want the tree gone, and its subscribers ended", deleteErr, sub.Err(), childSub.Err(), childErr)
	}
	for name, err := range unknown {
		if !errors.Is(err, ledger.ErrNotFound) {
			t.Errorf("%s of an unknown session %v; want not found", name, err)
		}
	}
}

// TestEngine_shutdownWaitsForItsSessionsUntilItsContextEnds: a shutdown
// whose context ended while a step runs on returns the context's error,
// and the engine takes no more wakes.
func TestEngine_shutdownWaitsForItsSessionsUntilItsContextEnds(t *testing.T) {
	t.Parallel()
	// Arrange
	started, hold := make(chan struct{}), make(chan struct{})
	appending := sync.OnceFunc(func() { close(started) })
	L := refusing(func(_ session.ID, e ledger.Entry) bool {
		if e.Kind == "call" {
			appending()
			<-hold
		}
		return false
	})
	e, _ := hostedWith(t, engine.Config{Ledger: L}, openaitest.ScriptedURL(t, openaitest.CallThenAnswer("stuck", `{}`)), registrytest.Manifest("stuck"), registrytest.Tools{Tools: map[string]func(registrytest.Call){
		"stuck": func(c registrytest.Call) { _, _ = c.End(agenthost.End{}) },
	}})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, session.Create{})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-started
	ended, cancel := context.WithCancel(ctx)
	cancel()

	// Act
	err = e.Shutdown(ended)
	close(hold)
	promptErr := e.Prompt(ctx, id, session.Prompt{Text: "more"})

	// Assert
	if !errors.Is(err, context.Canceled) || promptErr == nil || !strings.Contains(promptErr.Error(), "shut down") {
		t.Fatalf("shutdown %v, then a prompt %v; want its context's error, then the prompt refused", err, promptErr)
	}
}

// TestEngine_aSessionAnotherProcessOwnsIsReadButNotDriven: a process that
// did not create a session reads its status and head, and a prompt to it
// and a child of it fail naming its owner.
func TestEngine_aSessionAnotherProcessOwnsIsReadButNotDriven(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests atomic.Int32
	cfg := engine.Config{Ledger: memory.New(), Addr: "proc-a"}
	first, reg := hostedWith(t, cfg, caller(t, "none", &requests), registrytest.Manifest(), registrytest.Tools{})
	ctx := t.Context()
	id, err := first.CreateSession(ctx, session.Create{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Addr, cfg.Registry = "proc-b", reg
	second := start(t, cfg)

	// Act
	st, statusErr := second.Status(ctx, id)
	_, headErr := second.Head(ctx, id)
	_, child := second.CreateSession(ctx, session.Create{Parent: id})
	driven := map[string]error{"a prompt": second.Prompt(ctx, id, session.Prompt{Text: "hi"}), "a child": child}

	// Assert
	if statusErr != nil || headErr != nil || st.State != session.Running {
		t.Fatalf("status %+v %v, head %v; want the session read", st, statusErr, headErr)
	}
	for name, err := range driven {
		if owned, ok := errors.AsType[*engine.OwnerError](err); !ok || owned.Owner != "proc-a" || !strings.Contains(err.Error(), "proc-a") {
			t.Errorf("%s: %v; want an error naming proc-a", name, err)
		}
	}
}

// registered is an engine of cfg, over a memory ledger unless cfg has
// one, at proc unless cfg has an address, whose registry the test's
// agent host registered m with, with secrets s, serving the streams the
// engine opens with host, and its registry.
func registered(t *testing.T, cfg engine.Config, m agenthost.Manifest, s agenthost.Secrets, host registrytest.Tools) (*engine.Engine, *registry.Server) {
	t.Helper()
	reg := registry.New(registry.Config{})
	if _, err := registrytest.Register(t, reg, m, s, host.Serve); err != nil {
		t.Fatal(err)
	}
	if cfg.Ledger == nil {
		cfg.Ledger = memory.New()
	}
	cfg.Addr, cfg.Registry = cmp.Or(cfg.Addr, "proc"), reg
	return start(t, cfg), reg
}
