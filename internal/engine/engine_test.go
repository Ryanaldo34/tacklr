package engine_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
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

// TestEngine_everySubscriberReadsEveryEventHoweverLateItJoins: a subscriber
// that follows a turn, and one that joins once its events are more than an
// owner keeps in memory, both read each of them in order.
func TestEngine_everySubscriberReadsEveryEventHoweverLateItJoins(t *testing.T) {
	t.Parallel()
	// Arrange
	const n = 300
	calls := make([]message.ToolCall, n)
	for i := range calls {
		calls[i] = openaitest.Call(fmt.Sprintf("c%d", i), "echo", `{}`)
	}
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Role == message.RoleTool {
			return openaitest.Text("done")
		}
		return openaitest.Calls(calls...)
	})
	m := registrytest.Manifest("echo")
	m.Models[0].Window = 1 << 20
	e, _ := hosted(t, model, m, registrytest.Tools{Tools: map[string]func(registrytest.Call){"echo": func(c registrytest.Call) {
		_, _ = c.End(agenthost.End{Output: "ok"})
	}}})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, session.Create{})
	if err != nil {
		t.Fatal(err)
	}
	early, err := e.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	results := func(sub *engine.Subscription) int {
		got := 0
		until(t, sub, func(ev session.Event) bool {
			if ev.Type == session.EventToolResult {
				got++
			}
			return ev.Type == session.EventComplete || ev.Type == session.EventError
		})
		return got
	}

	// Act
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	followed := results(early)
	late, err := e.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	joined := results(late)

	// Assert
	if followed != n || joined != n {
		t.Fatalf("the subscriber that followed read %d results, the late one %d; want %d each", followed, joined, n)
	}
}

// failKind is the kind of ev's failure, or empty.
func failKind(ev session.Event) session.FailKind {
	if ev.Failure == nil {
		return ""
	}
	return ev.Failure.Kind
}
