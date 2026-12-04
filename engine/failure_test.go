package engine_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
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

// TestEngine_aSessionItCouldNotReadIsReadAgainOnItsNextWake: a session whose
// log cannot be read after a failed append stops; the next wake once the
// ledger is back reads it again, and the turn it ran goes on from its log,
// steered by the wake, and ends.
func TestEngine_aSessionItCouldNotReadIsReadAgainOnItsNextWake(t *testing.T) {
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
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-w.started
	exec(t, pool, "ALTER TABLE "+schema+".ledger_entries RENAME TO gone")
	close(w.release)
	unread := eventually(func() bool {
		_, err := e.Status(ctx, id)
		return err != nil
	})
	exec(t, pool, "ALTER TABLE "+schema+".gone RENAME TO ledger_entries")

	// Act
	err = e.Prompt(ctx, id, session.Prompt{Text: "again"})
	sub, subErr := e.Subscribe(ctx, id, 0)
	if subErr != nil {
		t.Fatal(subErr)
	}
	end := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete })
	st, stErr := e.Status(ctx, id)

	// Assert
	if !unread || err != nil {
		t.Fatalf("the session unread %v, the next wake %v; want it unread while the log was gone, then woken", unread, err)
	}
	if end.Type != session.EventComplete || stErr != nil || st.Result != "hi" || w.runs.Load() != 2 {
		t.Fatalf("end %+v, status %+v %v, the call ran %d times; want the turn ended, answering the wake, its call run again once", end, st, stErr, w.runs.Load())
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

// TestEngine_aSessionGoesOnWhenItsLedgerTakesItsJobAndItsSuspendAgain: a
// job the ledger refuses to create stops its session's run, which starts it
// once the ledger takes it; a start it refuses to log stops the run, which
// takes the job it started over; a suspend it refuses stops the run again.
// Once the ledger takes appends, the session suspends while its turn waits
// on the job. A close waits for the turn; a cancel stops it and the job,
// and the session closes. A cancel that the job's log refuses stops the
// session's run, which sends it again once the ledger takes it.
func TestEngine_aSessionGoesOnWhenItsLedgerTakesItsJobAndItsSuspendAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	L, pool, schema := pgLedger(t)
	buildStarted, buildStopped := make(chan struct{}), make(chan struct{})
	startBuild := tacklr.NewTool(tacklr.ToolConfig{Name: "start", Handler: func(ctx context.Context, cc *tacklr.CallContext) (string, error) {
		job, err := cc.Schedule(ctx, tacklr.JobRequest{Name: "build", Task: "b"})
		return job.ID, err
	}})
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		if testkit.LastMessage(msgs).Role == message.RoleTool {
			return testkit.Text("started")
		}
		return testkit.Calls(testkit.Call("c1", "start", `{}`))
	})
	e := start(t, engine.Config{
		Agent:  tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{startBuild}},
		Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc", RetryBackoff: 5 * time.Millisecond,
		Jobs: map[string]session.JobHandler{"build": func(ctx context.Context, _ string) (string, error) {
			close(buildStarted)
			<-ctx.Done()
			close(buildStopped)
			return "", ctx.Err()
		}},
	})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, session.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	reloaded := func(after ledger.Token) (ledger.Token, bool) {
		var tok ledger.Token
		ok := eventually(func() bool {
			sess, err := L.Session(ctx, id)
			tok = sess.Owner.Token
			return err == nil && tok > after
		})
		return tok, ok
	}
	exec(t, pool, "ALTER TABLE "+schema+".ledger_entries ADD CONSTRAINT refused CHECK (session_id = '"+string(id)+"') NOT VALID")

	// Act
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	_, jobRefused := reloaded(prompted)
	exec(t, pool, "ALTER TABLE "+schema+".ledger_entries DROP CONSTRAINT refused, ADD CONSTRAINT refused CHECK (NOT (session_id = '"+string(id)+"' AND kind = 'start')) NOT VALID")
	build := session.ID(tacklr.ChildID(string(id), "build", "c1", false))
	built := eventually(func() bool {
		_, err := L.Session(ctx, build)
		return err == nil
	})
	now, err := L.Session(ctx, id)
	if err != nil || !built {
		t.Fatalf("the job created %v, the session %v", built, err)
	}
	tok, startRefused := reloaded(now.Owner.Token)
	exec(t, pool, "ALTER TABLE "+schema+".ledger_entries DROP CONSTRAINT refused, ADD CONSTRAINT refused CHECK (NOT (session_id = '"+string(id)+"' AND kind = 'suspend')) NOT VALID")
	_, suspendRefused := reloaded(tok)
	exec(t, pool, "ALTER TABLE "+schema+".ledger_entries DROP CONSTRAINT refused")
	<-buildStarted
	suspended := eventually(func() bool {
		last, err := L.Last(ctx, id, "suspend")
		return err == nil && last.Seq > 1
	})
	now, err = L.Session(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	exec(t, pool, "ALTER TABLE "+schema+".ledger_entries ADD CONSTRAINT refused CHECK (NOT (session_id = '"+string(build)+"' AND kind = 'wake')) NOT VALID")
	closeErr := e.Close(ctx, id)
	cancelErr := e.Cancel(ctx, id)
	_, cancelRefused := reloaded(now.Owner.Token)
	exec(t, pool, "ALTER TABLE "+schema+".ledger_entries DROP CONSTRAINT refused")
	stopped := false
	select {
	case <-buildStopped:
		stopped = true
	case <-time.After(time.Minute):
	}
	closed := eventually(func() bool {
		_, err := e.Status(ctx, id)
		_, buildErr := e.Status(ctx, build)
		return errors.Is(err, session.ErrNotFound) && errors.Is(buildErr, session.ErrNotFound)
	})

	// Assert
	if !jobRefused || !startRefused || !suspendRefused || !suspended {
		t.Fatalf("stopped on the job %v, on its start %v, on the suspend %v, then suspended %v; want all", jobRefused, startRefused, suspendRefused, suspended)
	}
	if closeErr != nil || cancelErr != nil || !cancelRefused || !stopped || !closed {
		t.Fatalf("close %v, cancel %v, stopped on the job's cancel %v, the job stopped %v, both closed %v; want the job stopped, then both closed", closeErr, cancelErr, cancelRefused, stopped, closed)
	}
}

// TestEngine_aCloseWhoseEndIsRefusedClosesOnceTheLedgerTakesIt: a close
// whose end the ledger refuses stops the session's run, and closes it once
// the ledger takes it.
func TestEngine_aCloseWhoseEndIsRefusedClosesOnceTheLedgerTakesIt(t *testing.T) {
	t.Parallel()
	// Arrange
	L, pool, schema := pgLedger(t)
	e := start(t, engine.Config{
		Agent:  tacklr.AgentOptions{MaxWindowSize: 8192},
		Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc", RetryBackoff: 5 * time.Millisecond,
	})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, session.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	restore := refuse(t, pool, schema, "kind = 'end'")

	// Act
	closeErr := e.Close(ctx, id)
	unended := eventually(func() bool {
		now, err := L.Session(ctx, id)
		return err == nil && now.Owner.Token > prompted
	})
	restore()
	closed := eventually(func() bool {
		_, err := e.Status(ctx, id)
		return errors.Is(err, session.ErrNotFound)
	})

	// Assert
	if closeErr != nil || !unended || !closed {
		t.Fatalf("close %v, stopped on the end %v, then closed %v; want the session closed once its end was logged", closeErr, unended, closed)
	}
}
