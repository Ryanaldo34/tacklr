package engine_test

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/pgtest"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/ledger/postgres"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
)

// start is an engine of cfg, whose retries wait milliseconds unless cfg
// says, that shuts down with the test.
func start(t *testing.T, cfg engine.Config) *engine.Engine {
	t.Helper()
	cfg.Backoff = cmp.Or(cfg.Backoff, 5*time.Millisecond)
	e, err := engine.New(t.Context(), cfg)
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

// pgLedger is a Postgres ledger in a schema of its own, its pool, traced
// as a host's is (postgres.Configure), and the schema.
func pgLedger(t *testing.T) (*postgres.Store, *pgxpool.Pool, string) {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(pgtest.Conn(t))
	if err != nil {
		t.Fatal(err)
	}
	postgres.Configure(cfg)
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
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
	if _, err := pool.Exec(t.Context(), sql); err != nil {
		t.Fatal(err)
	}
}

// refuse makes the ledger in schema refuse each entry cond holds for (SQL
// over its session_id, kind and value), and so the whole write it is in,
// until restore runs. name tells the refusals of one ledger apart.
func refuse(t *testing.T, pool *pgxpool.Pool, schema, name, cond string) (restore func()) {
	t.Helper()
	fn := schema + ".refuse_" + name
	exec(t, pool, "CREATE FUNCTION "+fn+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "+
		"IF EXISTS (SELECT FROM (SELECT NEW.*) e WHERE "+cond+") THEN RAISE EXCEPTION 'refused'; END IF; "+
		"RETURN NEW; END $$")
	exec(t, pool, "CREATE TRIGGER refused_"+name+" BEFORE INSERT ON "+schema+".ledger_entries FOR EACH ROW EXECUTE FUNCTION "+fn+"()")
	return func() { exec(t, pool, "DROP TRIGGER refused_"+name+" ON "+schema+".ledger_entries") }
}

// waiter is a tool whose first run waits until release closes; every later
// run returns at once. runs counts them, started closes when the first
// begins, and thrice when the third does.
type waiter struct {
	tool                     *tacklr.Tool
	runs                     atomic.Int32
	started, release, thrice chan struct{}
}

func newWaiter(name string) *waiter {
	w := &waiter{started: make(chan struct{}), release: make(chan struct{}), thrice: make(chan struct{})}
	w.tool = tacklr.NewTool(tacklr.ToolConfig{Name: name, Handler: func(context.Context) (string, error) {
		switch w.runs.Add(1) {
		case 1:
			close(w.started)
			<-w.release
		case 3:
			close(w.thrice)
		}
		return name + "-ok", nil
	}})
	return w
}

// caller is a model that calls tool on "go", answers "done: " and the
// results once it has them, and "hi" to anything else. requests counts its
// requests.
func caller(t *testing.T, tool string, requests *atomic.Int32) model.Model {
	t.Helper()
	return openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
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
	tools := func(holds bool) []*tacklr.Tool {
		fast := tacklr.NewTool(tacklr.ToolConfig{Name: "fast", Handler: func(context.Context) (string, error) {
			fastRuns.Add(1)
			return "fast-ok", nil
		}})
		pay := tacklr.NewTool(tacklr.ToolConfig{Name: "pay", Handler: func(ctx context.Context, cc *tacklr.CallContext) (string, error) {
			receipt, err := tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) {
				return charges.Add(1), nil
			})
			if err == nil && holds {
				close(paying)
				<-ctx.Done()
				err = ctx.Err()
			}
			return fmt.Sprintf("receipt %d", receipt), err
		}})
		return []*tacklr.Tool{fast, pay}
	}
	model := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		requests.Add(1)
		if results := openaitest.ToolResults(msgs); len(results) > 0 {
			return openaitest.Text("done: " + strings.Join(results, ", "))
		}
		return openaitest.Calls(openaitest.Call("f1", "fast", `{}`), openaitest.Call("p1", "pay", `{}`))
	})
	L := memory.New()
	first := start(t, engine.Config{Agent: agent(model, tools(true)...), Ledger: L, Addr: "proc"})
	ctx := t.Context()
	id := create(t, first, engine.CreateSession{})
	sub := subscribe(t, first, id)
	if err := first.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-paying
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventToolResult && ev.Content == "fast-ok" })
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	// Act
	second := start(t, engine.Config{Agent: agent(model, tools(false)...), Ledger: L, Addr: "proc"})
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
	slow := tacklr.NewTool(tacklr.ToolConfig{Name: "slow", Handler: func(ctx context.Context) (string, error) {
		close(started)
		<-ctx.Done()
		return "", ctx.Err()
	}})
	L := memory.New()
	first := start(t, engine.Config{Agent: agent(caller(t, "slow", &requests), slow), Ledger: L, Addr: "proc"})
	ctx := t.Context()
	id := create(t, first, engine.CreateSession{})
	if err := first.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	// Act
	second := start(t, engine.Config{Agent: agent(caller(t, "slow", &requests)), Ledger: L, Addr: "proc"})
	cancelErr := second.Interrupt(ctx, id, engine.Interrupt{Cancel: true})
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
	model := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Role == message.RoleTool {
			return openaitest.Text("done")
		}
		return openaitest.Calls(calls...)
	})
	echo := tacklr.NewTool(tacklr.ToolConfig{Name: "echo", Handler: func(context.Context) (string, error) { return "ok", nil }})
	e := start(t, engine.Config{
		Agent:  tacklr.AgentOptions{Model: model, MaxWindowSize: 1 << 20, Tools: []*tacklr.Tool{echo}},
		Ledger: memory.New(), Addr: "proc",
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
	model := openaitest.HTTPModel(t, func(_ context.Context, _ []*message.Message, _ []string, ch chan<- openaitest.Chunk) {
		ch <- openaitest.Text("hel", "lo")
	})
	e := start(t, engine.Config{Agent: tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, Ledger: memory.New(), Addr: "proc"})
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
