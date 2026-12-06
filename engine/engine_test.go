package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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

// sealer is a sealer with a fixed key.
func sealer(t *testing.T) session.Sealer {
	t.Helper()
	s, err := session.NewAESGCM(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// start is an engine of cfg, whose retries wait milliseconds, that shuts
// down with the test.
func start(t *testing.T, cfg engine.Config) *engine.Engine {
	t.Helper()
	return startWithBackoff(t, cfg, 5*time.Millisecond)
}

// startWithBackoff is an engine of cfg whose first retry waits backoff,
// that shuts down with the test.
func startWithBackoff(t *testing.T, cfg engine.Config, backoff time.Duration) *engine.Engine {
	t.Helper()
	e, err := engine.NewWithBackoff(t.Context(), cfg, backoff)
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
// over its session_id and kind), and so the whole write it is in, until
// restore runs; refused reports whether it refused one yet.
func refuse(t *testing.T, pool *pgxpool.Pool, schema, cond string) (restore func(), refused func() bool) {
	t.Helper()
	exec(t, pool, "CREATE SEQUENCE "+schema+".refusals")
	exec(t, pool, "CREATE FUNCTION "+schema+".refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "+
		"IF EXISTS (SELECT FROM (SELECT NEW.*) e WHERE "+cond+") THEN PERFORM nextval('"+schema+".refusals'); RAISE EXCEPTION 'refused'; END IF; "+
		"RETURN NEW; END $$")
	exec(t, pool, "CREATE TRIGGER refused BEFORE INSERT ON "+schema+".ledger_entries FOR EACH ROW EXECUTE FUNCTION "+schema+".refuse()")
	restore = func() { exec(t, pool, "DROP TRIGGER refused ON "+schema+".ledger_entries") }
	refused = func() bool {
		var called bool
		return pool.QueryRow(context.Background(), "SELECT is_called FROM "+schema+".refusals").Scan(&called) == nil && called
	}
	return restore, refused
}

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
	return testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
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
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		requests.Add(1)
		if results := testkit.ToolResults(msgs); len(results) > 0 {
			return testkit.Text("done: " + strings.Join(results, ", "))
		}
		return testkit.Calls(testkit.Call("f1", "fast", `{}`), testkit.Call("s1", "slow", `{}`))
	})
	cfg := engine.Config{
		Agent:  tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{fast, slow}},
		Ledger: memory.New(),
		Sealer: sealer(t),
		Addr:   "proc-1",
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

// TestEngine_aCallThatRunsAgainAfterARestartGetsItsLoggedSideEffects: an
// engine that stops while a call waits to run a side effect again has
// logged the side effects that ended and the attempts that failed. The
// call runs again from the top on the engine that recovers the session:
// the side effect that ended returns its logged value, and the one that
// failed goes on with the attempts it has left.
func TestEngine_aCallThatRunsAgainAfterARestartGetsItsLoggedSideEffects(t *testing.T) {
	t.Parallel()
	// Arrange
	var charges, mails atomic.Int32
	pay := tacklr.NewTool(tacklr.ToolConfig{Name: "pay", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		receipt, err := tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(context.Context, string) (int32, error) {
			return charges.Add(1), nil
		})
		if err != nil {
			return "", err
		}
		_, err = tacklr.SideEffect(cc, "mail", tacklr.Retry{Attempts: 2, Backoff: time.Hour}, func(context.Context, string) (struct{}, error) {
			mails.Add(1)
			return struct{}{}, fmt.Errorf("mail: %w", tacklr.ErrNetwork)
		})
		return fmt.Sprintf("receipt %d, %v", receipt, err), nil
	}})
	var requests atomic.Int32
	cfg := engine.Config{Agent: agent(caller(t, "pay", &requests), pay), Ledger: memory.New(), Sealer: sealer(t), Addr: "proc"}
	first := start(t, cfg)
	ctx := t.Context()
	id := create(t, first, engine.CreateSession{})
	if err := first.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	logged := eventually(func() bool {
		effects, err := cfg.Ledger.Read(ctx, id, 1, math.MaxInt64, "effect")
		return err == nil && len(effects) == 2
	})
	if err := first.Shutdown(ctx); err != nil || !logged {
		t.Fatalf("shutdown %v, side effects logged %v", err, logged)
	}

	// Act
	second := start(t, cfg)
	recoverErr := second.Recover(ctx)
	end := until(t, subscribe(t, second, id), func(ev session.Event) bool {
		return ev.Type == session.EventComplete || ev.Type == session.EventError
	})
	st, stErr := second.Status(ctx, id)

	// Assert
	if recoverErr != nil || end.Type != session.EventComplete || stErr != nil || st.Result != "done: receipt 1, mail: network" {
		t.Fatalf("recover %v, end %+v, status %+v %v; want the turn ended with the first receipt and the mail's last failure", recoverErr, end, st, stErr)
	}
	if charges.Load() != 1 || mails.Load() != 2 {
		t.Fatalf("charged %d times, mailed %d; want 1 and 2", charges.Load(), mails.Load())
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

// TestEngine_aSessionStoppedMidRequestGoesOnWithTheRequest: an engine
// that stops while the model answers a step's results logs nothing for the
// request. A new engine takes the session back from the log and makes the
// request again, on the calls' results.
func TestEngine_aSessionStoppedMidRequestGoesOnWithTheRequest(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests, runs atomic.Int32
	answering := make(chan struct{})
	lookup := tacklr.NewTool(tacklr.ToolConfig{Name: "lookup", Timeout: time.Minute, Handler: func(context.Context) (string, error) {
		runs.Add(1)
		return "42", nil
	}})
	model := testkit.HTTPModel(t, func(ctx context.Context, msgs []*message.Message, _ []string, ch chan<- testkit.Chunk) {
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
		Ledger: L, Sealer: sealer(t), Addr: "proc-1",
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

	// Assert
	if recoverErr != nil || end.Type != session.EventComplete || stErr != nil || st.Result != "done: 42, 42" {
		t.Fatalf("recover %v, end %+v, status %+v %v; want the turn ended with both results", recoverErr, end, st, stErr)
	}
	if runs.Load() != 2 || requests.Load() != 2 {
		t.Fatalf("the calls ran %d times, the results were asked about %d times; want 2 and 2", runs.Load(), requests.Load())
	}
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
		Ledger: L, Sealer: sealer(t), Addr: "proc",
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
	if _, err := L.Append(ctx, ledger.Write{Session: ledger.Session{ID: id}, Entries: []ledger.Entry{{Kind: "wake", Value: json.RawMessage(`{"Kind":"cancel"}`)}}}); err != nil {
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
	if recoverErr != nil || failKind(end) != session.FailCancelled || requests.Load() != 1 {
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
	e := start(t, engine.Config{Agent: agent, Ledger: L, Sealer: sealer(t), Addr: "proc"})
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
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		if testkit.LastMessage(msgs).Role == message.RoleTool {
			return testkit.Text("done")
		}
		return testkit.Calls(calls...)
	})
	echo := tacklr.NewTool(tacklr.ToolConfig{Name: "echo", Handler: func(context.Context) (string, error) { return "ok", nil }})
	e := start(t, engine.Config{
		Agent:  tacklr.AgentOptions{Model: model, MaxWindowSize: 1 << 20, Tools: []*tacklr.Tool{echo}},
		Ledger: memory.New(), Sealer: sealer(t), Addr: "proc",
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
	model := testkit.HTTPModel(t, func(_ context.Context, _ []*message.Message, _ []string, ch chan<- testkit.Chunk) {
		ch <- testkit.Text("hel", "lo")
	})
	e := start(t, engine.Config{Agent: tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, Ledger: memory.New(), Sealer: sealer(t), Addr: "proc"})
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

// failKind is the kind of ev's failure, or empty.
func failKind(ev session.Event) session.FailKind {
	if ev.Failure == nil {
		return ""
	}
	return ev.Failure.Kind
}
