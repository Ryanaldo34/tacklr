package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/testkit"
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
		Ledger: L, Sealer: sealer(t), Addr: "proc",
	})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, engine.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := e.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-w.started
	restore, _ := refuse(t, pool, schema, "kind = 'call' OR kind = 'wake' OR session_id = 'late'")

	// Act
	close(w.release)
	ranAgain := eventually(func() bool { return w.runs.Load() >= 3 })
	steer := e.Prompt(ctx, id, engine.Prompt{Text: "steer"})
	_, refused := e.CreateSession(ctx, engine.CreateSession{SessionID: "late"})
	restore()
	end := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete })
	st, stErr := e.Status(ctx, id)
	late, lateErr := e.CreateSession(ctx, engine.CreateSession{SessionID: "late"})
	_, again := e.CreateSession(ctx, engine.CreateSession{SessionID: "late"})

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

// TestEngine_aSessionAnotherProcessOwnsIsReadButNotDriven: a process that
// did not create a session reads its status and head, and every operation
// that drives it, or adds a child to it, fails naming its owner.
func TestEngine_aSessionAnotherProcessOwnsIsReadButNotDriven(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests atomic.Int32
	cfg := engine.Config{
		Agent:  tacklr.AgentOptions{Model: caller(t, "none", &requests), MaxWindowSize: 8192},
		Ledger: memory.New(), Sealer: sealer(t), Addr: "proc-a",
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

// TestEngine_aJobGoesOnOnceItsLedgerTakesAppendsAgain: while the ledger
// refuses a job's side effect, the job runs again from its log, which
// runs the side effect again; while it refuses the job's end, the job
// runs again from its log, whose side effect returns its record. Once
// the ledger takes appends, the job's output arrives and the turn ends.
func TestEngine_aJobGoesOnOnceItsLedgerTakesAppendsAgain(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		refused string
		steps   func(int32) bool
	}{
		"its side effect": {"kind = 'effect'", func(n int32) bool { return n >= 2 }},
		"its end":         {"kind = 'wake'", func(n int32) bool { return n == 1 }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			L, pool, schema := pgLedger(t)
			armed := make(chan struct{})
			var steps atomic.Int32
			build := queue("build", "build", func(_ context.Context, jc *tacklr.CallContext) (string, error) {
				<-armed
				return tacklr.SideEffect(jc, "step", tacklr.Retry{}, func(context.Context, string) (string, error) {
					steps.Add(1)
					return "built", nil
				})
			})
			model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
				switch last := testkit.LastMessage(msgs); {
				case last.Content == "go":
					return testkit.Calls(testkit.Call("b1", "build", `{}`))
				case strings.Contains(last.Content, "(build)"):
					return testkit.Text(last.Content)
				}
				return testkit.Text("waiting")
			})
			e := start(t, engine.Config{Agent: tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{build}}, Ledger: L, Sealer: sealer(t), Addr: "proc"})
			ctx := t.Context()
			id := create(t, e, engine.CreateSession{})
			sub := subscribe(t, e, id)
			if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
				t.Fatal(err)
			}
			until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventToolResult })
			restore, refused := refuse(t, pool, schema, tc.refused)

			// Act
			close(armed)
			wasRefused := eventually(refused)
			restore()
			end := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete })
			st, err := e.Status(ctx, id)

			// Assert
			if !wasRefused || end.Type != session.EventComplete || err != nil || !strings.HasSuffix(st.Result, "(build) completed:\nbuilt") || !tc.steps(steps.Load()) {
				t.Fatalf("refused %v, end %+v, result %q %v, the step ran %d times; want the job's output once the ledger took it", wasRefused, end, st.Result, err, steps.Load())
			}
		})
	}
}
