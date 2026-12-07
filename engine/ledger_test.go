package engine_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
)

// TestEngine_aSessionGoesOnOnceItsLedgerTakesAppendsAgain: while the
// ledger refuses appends, a call's end, a job's side effect and a job's end
// are not logged, so the session and the jobs stop and run again from the
// log, and a prompt and a create fail. Once the ledger takes appends, the
// jobs' outputs arrive and the turn ends, and a create of the same id
// completes the one that failed. A reply whose step the ledger refuses is
// asked for again.
func TestEngine_aSessionGoesOnOnceItsLedgerTakesAppendsAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	L, pool, schema := pgLedger(t)
	w := newWaiter("wait")
	jobsGo := make(chan struct{})
	var marks, notes atomic.Int32
	marked, noted := make(chan struct{}), make(chan struct{})
	retried := func(runs *atomic.Int32, again chan struct{}) {
		<-jobsGo
		if runs.Add(1) == 2 {
			close(again)
		}
	}
	mark := queue("mark", "mark", func(_ context.Context, jc *tacklr.JobContext) (string, error) {
		retried(&marks, marked)
		return tacklr.SideEffect(jc, "mark", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (string, error) { return "marked", nil })
	})
	note := queue("note", "note", func(context.Context, *tacklr.JobContext) (string, error) {
		retried(&notes, noted)
		return "noted", nil
	})
	var mu sync.Mutex
	var seen []string
	answers := 0
	model := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		mu.Lock()
		defer mu.Unlock()
		for _, m := range msgs {
			seen = append(seen, m.Content)
		}
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("c1", "wait", `{}`), openaitest.Call("m1", "mark", `{}`), openaitest.Call("n1", "note", `{}`))
		}
		if answers++; answers == 1 {
			return openaitest.Text("a refused answer")
		}
		return openaitest.Text("done")
	})
	e := start(t, engine.Config{Agent: agent(model, w.tool, mark, note), Ledger: L, Addr: "proc"})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub, err := e.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-w.started
	running := 0
	until(t, sub, func(ev session.Event) bool {
		if ev.Type == session.EventToolResult && strings.HasPrefix(ev.Content, "queued") {
			running++
		}
		return running == 2
	})
	refuse(t, pool, schema, "answer", "kind = 'event' AND convert_from(value, 'UTF8') LIKE '%a refused answer%'")
	restore := refuse(t, pool, schema, "appends", "kind IN ('call', 'wake', 'effect') OR session_id = 'late'")

	// Act
	close(w.release)
	close(jobsGo)
	<-w.thrice
	<-marked
	<-noted
	steer := e.Prompt(ctx, id, engine.Prompt{Text: "steer"})
	_, refused := e.CreateSession(ctx, engine.CreateSession{SessionID: "late"})
	restore()
	end := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete })
	st, stErr := e.Status(ctx, id)
	late, lateErr := e.CreateSession(ctx, engine.CreateSession{SessionID: "late"})
	_, again := e.CreateSession(ctx, engine.CreateSession{SessionID: "late"})

	// Assert
	if steer == nil || refused == nil {
		t.Fatalf("the prompt %v, the create %v; want both failed while the ledger refused", steer, refused)
	}
	mu.Lock()
	defer mu.Unlock()
	arrived := func(output string) bool {
		return slices.ContainsFunc(seen, func(m string) bool { return strings.HasSuffix(m, "completed:\n"+output) })
	}
	if end.Type != session.EventComplete || stErr != nil || st.Result != "done" || answers < 2 || !arrived("marked") || !arrived("noted") {
		t.Fatalf("end %+v, status %+v %v, %d answers, the model saw %q; want both jobs' outputs, the refused answer asked again, then the turn complete", end, st, stErr, answers, seen)
	}
	if lateErr != nil || late != "late" || !errors.Is(again, session.ErrExists) {
		t.Fatalf("the create again %q %v, once more %v; want it completed, then taken", late, lateErr, again)
	}
}

// TestEngine_aLedgerThatFailsFailsItsReadsAndWrites: each read and write
// of a session fails with the ledger's error. Without its State, a
// session's step is not logged and the session cannot be read again: it
// stops, its subscriber ends with why, and a prompt to it fails. Without
// its log, a status and a subscriber's read fail; once the ledger's pool
// closes, a recover and a delete do.
func TestEngine_aLedgerThatFailsFailsItsReadsAndWrites(t *testing.T) {
	t.Parallel()
	// Arrange
	L, pool, schema := pgLedger(t)
	e := start(t, engine.Config{Agent: agent(openaitest.ScriptedModel(t, nil)), Ledger: L, Addr: "proc"})
	ctx := t.Context()
	stopped, watched, idle := create(t, e, engine.CreateSession{SessionID: "stopped"}), create(t, e, engine.CreateSession{}), create(t, e, engine.CreateSession{})
	stoppedSub := subscribe(t, e, stopped)
	subscribe(t, e, watched)
	refuse(t, pool, schema, "steps", "session_id = 'stopped' AND kind = 'step'")

	// Act
	if err := e.Prompt(ctx, stopped, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	exec(t, pool, "ALTER TABLE "+schema+".ledger_rows RENAME TO gone_rows")
	for range stoppedSub.Events() {
	}
	promptErr := e.Prompt(ctx, idle, engine.Prompt{Text: "go"})
	exec(t, pool, "ALTER TABLE "+schema+".gone_rows RENAME TO ledger_rows")
	exec(t, pool, "ALTER TABLE "+schema+".ledger_entries RENAME TO gone_entries")
	_, statusErr := e.Status(ctx, watched)
	sub, err := e.Subscribe(ctx, watched, 0)
	if err != nil {
		t.Fatal(err)
	}
	for range sub.Events() {
	}
	pool.Close()
	recoverErr := e.Recover(ctx)
	deleteErr := e.Delete(ctx, watched)

	// Assert
	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"the stopped session's subscriber": {stoppedSub.Err(), "ledger_rows"},
		"a prompt":                         {promptErr, "ledger_rows"},
		"a status":                         {statusErr, "ledger_entries"},
		"a subscriber":                     {sub.Err(), "ledger_entries"},
		"a recover":                        {recoverErr, "closed pool"},
		"a delete":                         {deleteErr, "closed pool"},
	} {
		if tc.err == nil || !strings.Contains(tc.err.Error(), tc.want) {
			t.Errorf("%s = %v, want the ledger's error naming %s", name, tc.err, tc.want)
		}
	}
}

// TestEngine_aSessionAnotherProcessOwnsIsReadButNotDriven: a process that
// did not create a session reads its status and head, and every operation
// that drives it, or adds a child to it, fails naming its owner.
func TestEngine_aSessionAnotherProcessOwnsIsReadButNotDriven(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests atomic.Int32
	cfg := engine.Config{
		Agent:  tacklr.AgentOptions{Model: caller(t, "none", &requests), MaxWindowSize: 8192},
		Ledger: memory.New(), Addr: "proc-a",
	}
	first := start(t, cfg)
	ctx := t.Context()
	id, err := first.CreateSession(ctx, engine.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Addr = "proc-b"
	second := start(t, cfg)

	// Act
	st, statusErr := second.Status(ctx, id)
	_, headErr := second.Head(ctx, id)
	_, subscribe := second.Subscribe(ctx, id, 0)
	_, child := second.CreateSession(ctx, engine.CreateSession{Parent: id})
	driven := map[string]error{
		"a prompt": second.Prompt(ctx, id, engine.Prompt{Text: "hi"}), "a resume": second.Resume(ctx, id, engine.Resume{}),
		"a cancel": second.Cancel(ctx, id), "a close": second.Close(ctx, id), "a subscribe": subscribe, "a child": child,
	}

	// Assert
	if statusErr != nil || headErr != nil || st.State != engine.Running {
		t.Fatalf("status %+v %v, head %v; want the session read", st, statusErr, headErr)
	}
	for name, err := range driven {
		if owned, ok := errors.AsType[*engine.OwnerError](err); !ok || owned.Owner != "proc-a" || !strings.Contains(err.Error(), "proc-a") {
			t.Errorf("%s: %v; want an error naming proc-a", name, err)
		}
	}
}
