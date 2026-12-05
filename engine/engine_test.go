package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/pgtest"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/ledger/postgres"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// start is an engine of cfg that shuts down with the test.
func start(t *testing.T, cfg engine.Config) *engine.Engine {
	t.Helper()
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

// pgLedger is a Postgres ledger in a schema of its own, its pool and the
// schema.
func pgLedger(t *testing.T) (*postgres.Store, *pgxpool.Pool, string) {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), pgtest.Conn(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	schema := pgtest.Schema(t)
	s, err := postgres.New(pool, postgres.Options{Schema: schema})
	if err == nil {
		err = s.Setup(t.Context())
	}
	if err != nil {
		t.Fatal(err)
	}
	return s, pool, schema
}

// exec runs sql on pool, failing the test when it fails.
func exec(t *testing.T, pool *pgxpool.Pool, sql string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql); err != nil {
		t.Fatal(err)
	}
}

// refuse makes the ledger in schema refuse each entry cond holds for (SQL
// over its session_id and kind), until the returned func runs.
func refuse(t *testing.T, pool *pgxpool.Pool, schema, cond string) func() {
	t.Helper()
	exec(t, pool, "ALTER TABLE "+schema+".ledger_entries ADD CONSTRAINT refused CHECK (NOT ("+cond+")) NOT VALID")
	return func() { exec(t, pool, "ALTER TABLE "+schema+".ledger_entries DROP CONSTRAINT refused") }
}

// prompted is a session's token once a client of the engine that created
// it took it over: its create's, then the take-over's.
const prompted ledger.Token = 2

// eventually reports whether done holds within a minute.
func eventually(done func() bool) bool {
	deadline := time.Now().Add(time.Minute)
	for !done() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
	return true
}

// waiter is a tool whose first run waits until release closes; every later
// run returns at once. runs counts them, and started closes when the first
// begins.
type waiter struct {
	tool             *tacklr.Tool
	runs             atomic.Int32
	started, release chan struct{}
}

func newWaiter(name string) *waiter {
	w := &waiter{started: make(chan struct{}), release: make(chan struct{})}
	w.tool = tacklr.NewTool(tacklr.ToolConfig{Name: name, Handler: func(context.Context) (string, error) {
		if w.runs.Add(1) == 1 {
			close(w.started)
			<-w.release
		}
		return name + "-ok", nil
	}})
	return w
}

// caller is a model that calls tool on "go", answers "done: " and the
// results once it has them, and "hi" to anything else. requests counts its
// requests.
func caller(t *testing.T, tool string, requests *atomic.Int32) tacklr.Model {
	t.Helper()
	return testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		requests.Add(1)
		switch last := testkit.LastMessage(msgs); {
		case last.Role == message.RoleTool:
			return testkit.Text("done: " + strings.Join(testkit.ToolResults(msgs), ", "))
		case last.Content == "go":
			return testkit.Calls(testkit.Call("c1", tool, `{}`))
		}
		return testkit.Text("hi")
	})
}

// TestEngine_aSessionStoppedMidStepGoesOnFromItsLog: an engine that stops
// while a reply's calls run logs nothing for the call still running. A new
// engine at the same address takes the session back from the log: the
// model request and the call that ended are not run again, the call that
// did not end runs, and the turn ends with both results.
func TestEngine_aSessionStoppedMidStepGoesOnFromItsLog(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests, fastRuns, slowRuns atomic.Int32
	slowStarted := make(chan struct{}, 1)
	fast := tacklr.NewTool(tacklr.ToolConfig{Name: "fast", Handler: func(context.Context) (string, error) {
		fastRuns.Add(1)
		return "fast-ok", nil
	}})
	slow := tacklr.NewTool(tacklr.ToolConfig{Name: "slow", Handler: func(ctx context.Context) (string, error) {
		if slowRuns.Add(1) == 1 {
			slowStarted <- struct{}{}
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "slow-ok", nil
	}})
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		requests.Add(1)
		if results := testkit.ToolResults(msgs); len(results) > 0 {
			return testkit.Text("done: " + strings.Join(results, ", "))
		}
		return testkit.Calls(testkit.Call("f1", "fast", `{}`), testkit.Call("s1", "slow", `{}`))
	})
	cfg := engine.Config{
		Agent:   tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{fast, slow}},
		Ledger:  memory.New(),
		Secrets: session.NewMemorySecretStorage(),
		Addr:    "proc-1",
	}
	first := start(t, cfg)
	ctx := t.Context()
	id, err := first.CreateSession(ctx, engine.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := first.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-slowStarted
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventToolResult && ev.Content == "fast-ok" })
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	// Act
	second := start(t, cfg)
	recoverErr := second.Recover(ctx)
	resumed, err := second.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	end := until(t, resumed, func(ev session.Event) bool { return ev.Type == session.EventComplete || ev.Type == session.EventError })
	st, stErr := second.Status(ctx, id)

	// Assert
	if recoverErr != nil || end.Type != session.EventComplete || stErr != nil || st.Result != "done: fast-ok, slow-ok" {
		t.Fatalf("recover %v, end %+v, status %+v %v; want the turn ended with both results", recoverErr, end, st, stErr)
	}
	if requests.Load() != 2 || fastRuns.Load() != 1 || slowRuns.Load() != 2 {
		t.Fatalf("%d model requests, fast ran %d times, slow %d; want 2, 1 and 2", requests.Load(), fastRuns.Load(), slowRuns.Load())
	}
}

// until reads sub until an event done holds for, and returns it.
func until(t *testing.T, sub *engine.Subscription, done func(session.Event) bool) session.Event {
	t.Helper()
	timeout := time.After(time.Minute)
	for {
		select {
		case ev, ok := <-sub.Events():
			if !ok {
				t.Fatalf("subscription closed: %v", sub.Err())
			}
			if done(ev) {
				return ev
			}
		case <-timeout:
			t.Fatal("no such event")
		}
	}
}

// TestEngine_aSessionStoppedMidRequestDoesNotRunItsCallsAgain: an engine
// that stops while the model answers a step's results logs nothing for the
// request. A new engine takes the session back from the log: the calls,
// which ended, are not run again, and the request is. A copy of the log
// that lost the calls' entries does not replay, and stays as it was.
func TestEngine_aSessionStoppedMidRequestDoesNotRunItsCallsAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests, runs atomic.Int32
	answering := make(chan struct{})
	lookup := tacklr.NewTool(tacklr.ToolConfig{Name: "lookup", Timeout: time.Minute, Handler: func(context.Context) (string, error) {
		runs.Add(1)
		return "42", nil
	}})
	model := testkit.HTTPModel(t, func(ctx context.Context, msgs []*message.Message, _ []string, ch chan<- tacklr.LLMResponseChunk) {
		results := testkit.ToolResults(msgs)
		switch {
		case len(results) == 0:
			ch <- testkit.Calls(testkit.Call("l1", "lookup", `{}`), testkit.Call("l2", "lookup", `{}`))
		case requests.Add(1) == 1:
			close(answering)
			<-ctx.Done()
		default:
			ch <- testkit.Text("done: " + strings.Join(results, ", "))
		}
	})
	L := memory.New()
	cfg := engine.Config{
		Agent:  tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{lookup}},
		Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc-1",
	}
	first := start(t, cfg)
	ctx := t.Context()
	id, err := first.CreateSession(ctx, engine.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-answering
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	// Act
	second := start(t, cfg)
	recoverErr := second.Recover(ctx)
	sub, err := second.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	end := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete || ev.Type == session.EventError })
	st, stErr := second.Status(ctx, id)
	tail := copyWithoutCalls(t, L, id, "copy", "proc-3")
	cfg.Addr = "proc-3"
	third := start(t, cfg)
	copyRecover := third.Recover(ctx)
	copyStop := third.Shutdown(ctx)
	copied, copyErr := L.Session(ctx, "copy")

	// Assert
	if recoverErr != nil || end.Type != session.EventComplete || stErr != nil || st.Result != "done: 42, 42" {
		t.Fatalf("recover %v, end %+v, status %+v %v; want the turn ended with both results", recoverErr, end, st, stErr)
	}
	if runs.Load() != 2 || requests.Load() != 2 {
		t.Fatalf("the calls ran %d times, the results were asked about %d times; want 2 and 2", runs.Load(), requests.Load())
	}
	if copyRecover != nil || copyStop != nil || copyErr != nil || copied.Tail != tail {
		t.Fatalf("the copy: recover %v, stop %v, tail %d %v; want it stopped at %d", copyRecover, copyStop, copied.Tail, copyErr, tail)
	}
}

// copyWithoutCalls copies id's log through its first Tools step, less the
// entries of its calls, to a new session to owned by addr, and returns its
// tail.
func copyWithoutCalls(t *testing.T, L ledger.Store, id, to session.ID, addr string) session.Seq {
	t.Helper()
	ctx := t.Context()
	all, err := L.Read(ctx, id, 1, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var entries []ledger.Entry
	for _, en := range all {
		if en.Kind != "call" {
			en.Seq = 0
			entries = append(entries, en)
		}
		if en.Kind == "tools" {
			break
		}
	}
	if err := L.Create(ctx, ledger.Session{ID: to, Root: to, Owner: ledger.Owner{Addr: addr}}, entries); err != nil {
		t.Fatal(err)
	}
	return session.Seq(len(entries))
}

// TestEngine_aCancelInItsLogStopsTheStepItsSessionGoesOnWith: a session
// that stopped mid-step with a cancel in its mailbox goes on cancelled: the
// step it runs again stops at once, and its turn fails as cancelled
// without asking the model again.
func TestEngine_aCancelInItsLogStopsTheStepItsSessionGoesOnWith(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests, runs atomic.Int32
	started := make(chan struct{})
	slow := tacklr.NewTool(tacklr.ToolConfig{Name: "slow", Handler: func(ctx context.Context) (string, error) {
		if runs.Add(1) == 1 {
			close(started)
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "slow-ok", nil
	}})
	L := memory.New()
	cfg := engine.Config{
		Agent:  tacklr.AgentOptions{Model: caller(t, "slow", &requests), MaxWindowSize: 8192, Tools: []*tacklr.Tool{slow}},
		Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc",
	}
	first := start(t, cfg)
	ctx := t.Context()
	id, err := first.CreateSession(ctx, engine.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	rec, err := L.Session(ctx, id)
	if err == nil {
		err = L.Append(ctx, id, rec.Owner.Token, rec.Tail, []ledger.Entry{{Kind: "wake", Value: json.RawMessage(`{"Kind":"cancel"}`)}})
	}
	if err != nil {
		t.Fatal(err)
	}

	// Act
	second := start(t, cfg)
	recoverErr := second.Recover(ctx)
	sub, err := second.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	end := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete || ev.Type == session.EventError })

	// Assert
	if recoverErr != nil || end.FailKind != session.FailCancelled || requests.Load() != 1 {
		t.Fatalf("recover %v, end %+v, %d model requests; want the turn cancelled after its one request", recoverErr, end, requests.Load())
	}
}

// TestEngine_aSessionDeletedWhileItRunsStops: a session whose tree is
// deleted while it runs stops and is not found.
func TestEngine_aSessionDeletedWhileItRunsStops(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests atomic.Int32
	L := memory.New()
	agent := tacklr.AgentOptions{Model: caller(t, "none", &requests), MaxWindowSize: 8192, SessionScope: func(ctx context.Context, id string) (brain.Scope, error) {
		return brain.Scope{}, L.Delete(ctx, session.ID(id))
	}}
	e := start(t, engine.Config{Agent: agent, Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc", RetryBackoff: 5 * time.Millisecond})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, engine.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}

	// Act
	promptErr := e.Prompt(ctx, id, engine.Prompt{Text: "go"})
	gone := eventually(func() bool {
		_, err := e.Status(ctx, id)
		return errors.Is(err, session.ErrNotFound)
	})

	// Assert
	if promptErr != nil || !gone {
		t.Fatalf("prompt %v, gone %v; want the session stopped and gone", promptErr, gone)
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
		calls[i] = testkit.Call(fmt.Sprintf("c%d", i), "echo", `{}`)
	}
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		if testkit.LastMessage(msgs).Role == message.RoleTool {
			return testkit.Text("done")
		}
		return testkit.Calls(calls...)
	})
	echo := tacklr.NewTool(tacklr.ToolConfig{Name: "echo", Handler: func(context.Context) (string, error) { return "ok", nil }})
	e := start(t, engine.Config{
		Agent:  tacklr.AgentOptions{Model: model, MaxWindowSize: 1 << 20, Tools: []*tacklr.Tool{echo}},
		Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc",
	})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, engine.CreateSession{})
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
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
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

// TestEngine_aSubscriberReadsAReplysDeltasThenItsMessage: a subscriber
// reads the model's deltas as it streams, then the complete message with
// its full text, then the turn's end.
func TestEngine_aSubscriberReadsAReplysDeltasThenItsMessage(t *testing.T) {
	t.Parallel()
	// Arrange
	model := testkit.HTTPModel(t, func(_ context.Context, _ []*message.Message, _ []string, ch chan<- tacklr.LLMResponseChunk) {
		ch <- tacklr.LLMResponseChunk{Type: session.EventMessage, Content: "hel"}
		ch <- tacklr.LLMResponseChunk{Type: session.EventMessage, Content: "lo"}
		ch <- tacklr.LLMResponseChunk{Type: session.EventMessage, IsComplete: true}
	})
	e := start(t, engine.Config{Agent: tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc"})
	id, err := e.CreateSession(t.Context(), engine.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := e.Subscribe(t.Context(), id, 0)
	if err != nil {
		t.Fatal(err)
	}

	// Act
	if err := e.Prompt(t.Context(), id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	var got []string
	until(t, sub, func(ev session.Event) bool {
		got = append(got, fmt.Sprintf("%s %v %s", ev.Type, ev.Delta, ev.Content))
		return ev.Type == session.EventComplete
	})

	// Assert
	if want := []string{"message true hel", "message true lo", "message false hello", "complete false "}; !slices.Equal(got, want) {
		t.Fatalf("events %q; want %q", got, want)
	}
}
