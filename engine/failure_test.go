package engine_test

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/session"
)

// TestEngine_aSessionGoesOnOnceItsLedgerTakesAppendsAgain: while the ledger
// refuses appends, a call's end is not logged, so the session stops and runs
// the call again from its log, and a prompt and a create fail. Once the ledger takes
// appends, the turn ends, and a create of the same id completes the one
// that failed.
func TestEngine_aSessionGoesOnOnceItsLedgerTakesAppendsAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	L, pool, schema := pgLedger(t)
	var requests atomic.Int32
	w := newWaiter("wait")
	e := start(t, engine.Config{
		Agent:  tacklr.AgentOptions{Model: caller(t, "wait", &requests), MaxWindowSize: 8192, Tools: []*tacklr.Tool{w.tool}},
		Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc", RetryBackoff: 5 * time.Millisecond,
	})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, session.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := e.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-w.started
	restore := refuse(t, pool, schema, "kind = 'call' OR kind = 'wake' OR session_id = 'late'")

	// Act
	close(w.release)
	ranAgain := eventually(func() bool { return w.runs.Load() >= 3 })
	steer := e.Prompt(ctx, id, session.Prompt{Text: "steer"})
	_, refused := e.CreateSession(ctx, session.CreateSession{SessionID: "late"})
	restore()
	end := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete })
	st, stErr := e.Status(ctx, id)
	late, lateErr := e.CreateSession(ctx, session.CreateSession{SessionID: "late"})
	_, again := e.CreateSession(ctx, session.CreateSession{SessionID: "late"})

	// Assert
	if !ranAgain || steer == nil || refused == nil {
		t.Fatalf("the call ran %d times, the prompt %v, the create %v; want it run again while refused, and the prompt and the create failed", w.runs.Load(), steer, refused)
	}
	if end.Type != session.EventComplete || stErr != nil || st.Result != "done: wait-ok" {
		t.Fatalf("end %+v, status %+v %v; want the turn ended with the call's result", end, st, stErr)
	}
	if lateErr != nil || late != "late" || !errors.Is(again, session.ErrExists) {
		t.Fatalf("the create again %q %v, once more %v; want it completed, then taken", late, lateErr, again)
	}
}

// TestEngine_anotherOwnerTakesTheSessionOver: an engine that reads a session
// another one runs takes it over and runs it from its log; the first
// engine's next append is fenced off, so it logs nothing more and asks the
// model nothing more.
func TestEngine_anotherOwnerTakesTheSessionOver(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests atomic.Int32
	w := newWaiter("wait")
	cfg := engine.Config{
		Agent:  tacklr.AgentOptions{Model: caller(t, "wait", &requests), MaxWindowSize: 8192, Tools: []*tacklr.Tool{w.tool}},
		Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc-a",
	}
	first := start(t, cfg)
	ctx := t.Context()
	id, err := first.CreateSession(ctx, session.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-w.started
	cfg.Addr = "proc-b"
	second := start(t, cfg)

	// Act
	sub, err := second.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	end := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete })
	close(w.release)
	stopErr := first.Shutdown(ctx)
	st, stErr := second.Status(ctx, id)

	// Assert
	if end.Type != session.EventComplete || stopErr != nil || stErr != nil || st.Result != "done: wait-ok" {
		t.Fatalf("end %+v, stop %v, status %+v %v; want the turn ended by the second engine", end, stopErr, st, stErr)
	}
	if requests.Load() != 2 || w.runs.Load() != 2 {
		t.Fatalf("%d model requests, %d runs of the call; want 2 and 2: the fenced engine went no further", requests.Load(), w.runs.Load())
	}
}
