package engine_test

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// TestEngine_aSessionGoesOnOnceItsLedgerTakesAppendsAgain: while the
// ledger refuses appends, a call's end is not logged, so the session stops
// and its agent host's jobs, whose streams end with its run, are lost, and
// a prompt and a create fail; the jobs run again from the log. Once the ledger takes appends, the
// jobs' outputs arrive and the turn ends, and a create of the same id
// completes the one that failed. A reply whose step the ledger refuses is
// asked for again.
func TestEngine_aSessionGoesOnOnceItsLedgerTakesAppendsAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	var down atomic.Bool
	L := refusing(func(id session.ID, e ledger.Entry) bool {
		return e.Kind == "event" && bytes.Contains(e.Value, []byte("a refused answer")) ||
			down.Load() && (id == "late" || slices.Contains([]ledger.Kind{"call", "wake", "effect"}, e.Kind))
	})
	w := newWaiter("wait")
	jobsGo := make(chan struct{})
	var marks, notes atomic.Int32
	marked, noted := make(chan struct{}), make(chan struct{})
	jobsStarted := make(chan struct{}, 2)
	retried := func(runs *atomic.Int32, again chan struct{}) {
		select {
		case jobsStarted <- struct{}{}:
		default:
		}
		<-jobsGo
		if runs.Add(1) == 2 {
			close(again)
		}
	}
	tools := map[string]func(registrytest.Call){
		"wait": w.run,
		"mark": queue("mark", func(c registrytest.Call) agenthost.End {
			retried(&marks, marked)
			v, err := effect(c, "mark", "mark", func() string { return "marked" })
			return agenthost.End{Output: v, Error: errorOf(err)}
		}),
		"note": queue("note", func(registrytest.Call) agenthost.End {
			retried(&notes, noted)
			return agenthost.End{Output: "noted"}
		}),
	}
	var mu sync.Mutex
	var seen []string
	answers := 0
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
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
	e, _ := hostedWith(t, engine.Config{Ledger: L}, model, registrytest.Manifest("mark", "note", "wait"), registrytest.Tools{Tools: tools})
	ctx := t.Context()
	id := create(t, e, session.Create{})
	sub, err := e.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-w.started
	<-jobsStarted
	<-jobsStarted
	down.Store(true)

	// Act
	close(w.release)
	<-logs.logged(fmt.Sprintf(`msg="session run stopped" area=runtime session=%s`, id))
	close(jobsGo)
	<-logs.logged(fmt.Sprintf("job=%s/m1/mark", id))
	<-logs.logged(fmt.Sprintf("job=%s/n1/note", id))
	steer := e.Prompt(ctx, id, session.Prompt{Text: "steer"})
	_, refused := e.CreateSession(ctx, session.Create{ID: "late"})
	down.Store(false)
	<-marked
	<-noted
	end := last(untilEnd(t, sub))
	st, stErr := e.Status(ctx, id)
	late, lateErr := e.CreateSession(ctx, session.Create{ID: "late"})
	_, again := e.CreateSession(ctx, session.Create{ID: "late"})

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
	if lateErr != nil || late != "late" || !errors.Is(again, ledger.ErrExists) {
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
	errRows, errEntries, errDown := errors.New("rows"), errors.New("entries"), errors.New("down")
	var failing atomic.Value
	failing.Store("")
	L := memory.New()
	L.Fault = func(method string, id session.ID, writes []ledger.Write) error {
		switch phase := failing.Load(); {
		case phase == "rows" && method == "State":
			return errRows
		case phase == "steps" || phase == "rows":
			if slices.ContainsFunc(writes, func(w ledger.Write) bool {
				return w.ID == "stopped" && slices.ContainsFunc(w.Entries, func(e ledger.Entry) bool { return e.Kind == "step" })
			}) {
				return errRefused
			}
		case phase == "entries":
			if method == "Read" {
				return errEntries
			}
		case phase == "down":
			return errDown
		}
		return nil
	}
	e, _ := hostedWith(t, engine.Config{Ledger: L}, openaitest.ScriptedURL(t, nil), registrytest.Manifest(), registrytest.Tools{})
	ctx := t.Context()
	stopped, watched, idle := create(t, e, session.Create{ID: "stopped"}), create(t, e, session.Create{}), create(t, e, session.Create{})
	stoppedSub := subscribe(t, e, stopped)
	subscribe(t, e, watched)
	failing.Store("steps")

	// Act
	if err := e.Prompt(ctx, stopped, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	failing.Store("rows")
	for range stoppedSub.Events() {
	}
	promptErr := e.Prompt(ctx, idle, session.Prompt{Text: "go"})
	failing.Store("entries")
	_, statusErr := e.Status(ctx, watched)
	sub, err := e.Subscribe(ctx, watched, 0)
	if err != nil {
		t.Fatal(err)
	}
	for range sub.Events() {
	}
	failing.Store("down")
	recoverErr := e.Recover(ctx)
	deleteErr := e.Delete(ctx, watched)

	// Assert
	for name, tc := range map[string]struct {
		err, want error
	}{
		"the stopped session's subscriber": {stoppedSub.Err(), errRows},
		"a prompt":                         {promptErr, errRows},
		"a status":                         {statusErr, errEntries},
		"a subscriber":                     {sub.Err(), errEntries},
		"a recover":                        {recoverErr, errDown},
		"a delete":                         {deleteErr, errDown},
	} {
		if !errors.Is(tc.err, tc.want) {
			t.Errorf("%s = %v, want the ledger's error %v", name, tc.err, tc.want)
		}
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
