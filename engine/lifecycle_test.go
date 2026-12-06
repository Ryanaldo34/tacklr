package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// TestNew_refusesAConfigWithoutItsStoresItsAddressOrAnAgentItCanRun: an
// engine needs a ledger, its own address, and an agent
// that passes its checks at boot.
func TestNew_refusesAConfigWithoutItsStoresItsAddressOrAnAgentItCanRun(t *testing.T) {
	t.Parallel()
	agent := tacklr.AgentOptions{Model: testkit.ScriptedModel(t, nil), MaxWindowSize: 8192}
	full := engine.Config{Agent: agent, Ledger: memory.New(), Addr: "proc"}
	for name, cfg := range map[string]engine.Config{
		"no ledger":  {Agent: agent, Addr: full.Addr},
		"no address": {Agent: agent, Ledger: full.Ledger},
		"no model":   {Ledger: full.Ledger, Addr: full.Addr},
	} {
		if _, err := engine.New(t.Context(), cfg); err == nil {
			t.Errorf("an engine with %s was made", name)
		}
	}
}

// TestEngine_aClosedSessionStopsAndClosesItsJobs: a specialist's session
// that ended takes no prompt and closes on its own close. A session closed
// while a job of its runs stops the job.
func TestEngine_aClosedSessionStopsAndClosesItsJobs(t *testing.T) {
	t.Parallel()
	// Arrange
	buildStarted, buildStopped := make(chan struct{}), make(chan struct{})
	startBuild := queue("start", "build", func(ctx context.Context, _ *tacklr.CallContext) (string, error) {
		close(buildStarted)
		<-ctx.Done()
		close(buildStopped)
		return "", ctx.Err()
	})
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		switch testkit.LastMessage(msgs).Content {
		case "quick":
			return testkit.Text("quick-done")
		case "go":
			return testkit.Calls(
				testkit.Call("sp1", "spawn_specialist", `{"specialist":"quick","task_description_and_context":"quick","block":false}`),
				testkit.Call("c1", "start", `{}`))
		}
		return testkit.Fail(http.StatusBadRequest, "model down")
	})
	agent := tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{startBuild}}
	agent.Specialists = []*tacklr.Specialist{{Name: "quick", Model: model}}
	L := memory.New()
	e := start(t, engine.Config{Agent: agent, Ledger: L, Addr: "proc"})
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
	results := map[string]string{}
	failed := until(t, sub, func(ev session.Event) bool {
		if ev.Type == session.EventToolResult {
			results[ev.MessageID] = ev.Content
		}
		return ev.Type == session.EventError
	})
	quickID, _, _ := strings.Cut(strings.TrimPrefix(results["sp1"], "Specialist "), " ")
	quick := session.ID(quickID)
	<-buildStarted
	quickEnded := eventually(func() bool {
		st, err := e.Status(ctx, quick)
		return err == nil && st.State == engine.Complete
	})
	delivered := eventually(func() bool {
		jobs, err := e.Jobs(ctx, id)
		return err == nil && !slices.ContainsFunc(jobs, func(j tacklr.Job) bool { return j.ID == string(quick) })
	})
	read, readErr := start(t, engine.Config{Agent: agent, Ledger: L, Addr: "reader"}).Status(ctx, quick)
	promptEnded := e.Prompt(ctx, quick, engine.Prompt{Text: "more"})
	closeEnded := e.Close(ctx, quick)
	_, quickGone := e.Status(ctx, quick)

	// Act
	closeErr := e.Close(ctx, id)
	select {
	case <-buildStopped:
	case <-time.After(time.Minute):
		t.Fatal("the job did not stop")
	}
	_, gone := e.Status(ctx, id)

	// Assert
	if !delivered || readErr != nil || read.State != engine.Complete {
		t.Fatalf("its end delivered %v, read by another engine %+v %v; want it delivered and complete", delivered, read, readErr)
	}
	if !strings.Contains(failed.Content, "model down") || !quickEnded {
		t.Fatalf("turn %+v, the specialist ended %v; want the turn failed with its jobs running and the specialist done", failed, quickEnded)
	}
	if !errors.Is(promptEnded, session.ErrNotFound) || closeEnded != nil || !errors.Is(quickGone, session.ErrNotFound) {
		t.Fatalf("a prompt to the ended job %v, its close %v, then %v; want not found, closed, not found", promptEnded, closeEnded, quickGone)
	}
	if closeErr != nil || !errors.Is(gone, session.ErrNotFound) {
		t.Fatalf("close %v, the session %v; want it closed", closeErr, gone)
	}
}

// TestEngine_deleteErasesAClosedTree: a closed session is not found, by its
// engine and by another one that reads its log, nor among its parent's
// jobs; a close that cannot forget the session's messages at first forgets
// them once it can. Deleting its tree erases it and the sessions created
// under it. An unknown session, or parent, is not found.
func TestEngine_deleteErasesAClosedTree(t *testing.T) {
	t.Parallel()
	// Arrange
	knowledge, err := brain.NewEngine(brain.NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	ns := brain.Namespace{{Name: "org", Value: "acme"}}
	var mu sync.Mutex
	forgets := map[string]int{}
	flaky := func(_ context.Context, id string) (brain.Scope, error) {
		mu.Lock()
		defer mu.Unlock()
		if forgets[id]++; forgets[id] == 1 {
			return brain.Scope{}, errors.New("no scope yet")
		}
		return brain.Scope{Namespace: ns}, nil
	}
	cfg := engine.Config{
		Agent:  tacklr.AgentOptions{Model: testkit.ScriptedModel(t, func([]*message.Message) testkit.Chunk { return testkit.Text("hi") }), MaxWindowSize: 8192, Brain: knowledge, SearchNamespace: ns, SessionScope: flaky},
		Ledger: memory.New(), Addr: "proc-a",
	}
	e := start(t, cfg)
	ctx := t.Context()
	root, err := e.CreateSession(ctx, engine.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	child, err := e.CreateSession(ctx, engine.CreateSession{Parent: root})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := e.Subscribe(ctx, root, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	for range sub.Events() {
	}
	if err := e.Close(ctx, child); err != nil {
		t.Fatal(err)
	}
	if !eventually(func() bool {
		_, err := e.Status(ctx, child)
		return errors.Is(err, session.ErrNotFound)
	}) {
		t.Fatal("the child did not close")
	}
	if err := e.Close(ctx, root); err != nil {
		t.Fatal(err)
	}
	closed := eventually(func() bool {
		_, err := e.Status(ctx, root)
		mu.Lock()
		defer mu.Unlock()
		return errors.Is(err, session.ErrNotFound) && forgets[string(root)] == 2
	})
	cfg.Addr = "proc-b"
	other := start(t, cfg)
	_, read := other.Status(ctx, root)

	// Act
	deleteErr := e.Delete(ctx, root)
	_, childErr := other.Status(ctx, child)
	_, orphan := e.CreateSession(ctx, engine.CreateSession{Parent: "nope"})
	_, head := e.Head(ctx, "nope")
	_, subscribe := e.Subscribe(ctx, "nope", 0)
	_, jobs := e.Jobs(ctx, "nope")
	_, status := e.Status(ctx, "nope")
	unknown := map[string]error{
		"a close": e.Close(ctx, "nope"), "a resume": e.Resume(ctx, "nope", engine.Resume{}), "a cancel": e.Cancel(ctx, "nope"), "a renewal": e.Renewed(ctx, "nope"),
		"a prompt": e.Prompt(ctx, "nope", engine.Prompt{Text: "hi"}), "a status": status,
		"a head": head, "a subscribe": subscribe, "its jobs": jobs, "a child of it": orphan,
	}

	// Assert
	if sub.Err() != nil || !closed || !errors.Is(read, session.ErrNotFound) {
		t.Fatalf("closed subscription %v, the session closed %v, read by another engine %v; want no error, closed, not found", sub.Err(), closed, read)
	}
	if deleteErr != nil || !errors.Is(childErr, session.ErrNotFound) {
		t.Fatalf("delete %v, then its child %v; want the tree gone", deleteErr, childErr)
	}
	for name, err := range unknown {
		if !errors.Is(err, session.ErrNotFound) {
			t.Errorf("%s of an unknown session %v; want not found", name, err)
		}
	}
}

// TestEngine_aLogItCannotReadIsNotRun: a session whose log is not one the
// engine wrote is not run: Recover names each one whose state, State rows
// or mailbox it cannot read, or that has no state; a
// prompt to one fails; a subscription to one whose events it cannot
// read ends with the error; and the close of its parent reaches its log.
func TestEngine_aLogItCannotReadIsNotRun(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	ctx := t.Context()
	state := json.RawMessage(`{"Next":{"kind":"take","block":true}}`)
	step := func(rows ...session.Row) ledger.Entry {
		changes := []session.RowChange{{Row: session.Row{Kind: "engine", Value: state}}}
		for _, r := range rows {
			changes = append(changes, session.RowChange{Row: r})
		}
		return ledger.Entry{Kind: "step", Value: json.RawMessage(`{}`), Changes: changes}
	}
	logs := map[session.ID][]ledger.Entry{
		"bad state":  {{Kind: "step", Value: json.RawMessage(`{}`), Changes: []session.RowChange{{Row: session.Row{Kind: "engine", Value: json.RawMessage(`1`)}}}}},
		"bad call":   {step(session.Row{Kind: "call", Key: "0", Value: json.RawMessage(`1`)})},
		"bad row":    {step(session.Row{Kind: "unknown", Key: "k", Value: json.RawMessage(`1`)})},
		"bad wake":   {step(), {Kind: "wake", Value: json.RawMessage(`1`)}},
		"bad event":  {step(), {Kind: "event", Value: json.RawMessage(`1`)}},
		"never made": {},
		"parent":     {step(), {Kind: "wake", Value: json.RawMessage(`{"Kind":"close"}`)}},
	}
	for id, entries := range logs {
		rec := ledger.Session{ID: id, Root: id, Owner: "proc"}
		if id == "bad state" {
			rec.Parent = "parent"
		}
		if _, err := L.Append(ctx, ledger.Write{Session: rec, Create: true, Entries: entries}); err != nil {
			t.Fatal(err)
		}
	}
	e := start(t, engine.Config{Agent: tacklr.AgentOptions{Model: testkit.ScriptedModel(t, nil), MaxWindowSize: 8192}, Ledger: L, Addr: "proc"})

	// Act
	recoverErr := e.Recover(ctx)
	promptErr := e.Prompt(ctx, "bad row", engine.Prompt{Text: "go"})
	sub, subErr := e.Subscribe(ctx, "bad event", 0)
	if subErr != nil {
		t.Fatal(subErr)
	}
	for range sub.Events() {
	}
	closed := eventually(func() bool {
		wakes, err := L.Read(ctx, "bad state", 1, 9, "wake")
		return err == nil && len(wakes) == 1 && strings.Contains(string(wakes[0].Value), "close")
	})

	// Assert
	if !closed {
		t.Error("the parent's close did not reach its child's log")
	}
	for _, id := range []string{"bad state", "bad call", "bad row", "bad wake", "never made"} {
		if recoverErr == nil || !strings.Contains(recoverErr.Error(), id) {
			t.Errorf("recover %v; want it to name %s", recoverErr, id)
		}
	}
	if promptErr == nil || sub.Err() == nil {
		t.Errorf("prompt %v, subscription %v; want both failed", promptErr, sub.Err())
	}
}

// TestEngine_reportsALedgerItCannotUse: an engine whose log entries or
// State rows are gone cannot read a session's status or follow its log; a
// session's close, which closes its child in the same write, completes once
// the ledger takes the child's entries again; an engine whose address the
// ledger refuses as an owner cannot create a session; and one whose ledger
// is gone cannot recover, create or delete.
func TestEngine_reportsALedgerItCannotUse(t *testing.T) {
	t.Parallel()
	// Arrange
	L, pool, schema := pgLedger(t)
	cfg := engine.Config{Agent: tacklr.AgentOptions{Model: testkit.ScriptedModel(t, nil), MaxWindowSize: 8192}, Ledger: L, Addr: "proc"}
	ctx := t.Context()
	first := start(t, cfg)
	id, err := first.CreateSession(ctx, engine.CreateSession{})
	var child session.ID
	if err == nil {
		child, err = first.CreateSession(ctx, engine.CreateSession{Parent: id})
	}
	if err == nil {
		err = first.Cancel(ctx, id)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !eventually(func() bool {
		head, err := first.Head(ctx, id)
		return err == nil && head == 3
	}) {
		t.Fatal("the session did not suspend")
	}
	exec(t, pool, "ALTER TABLE "+schema+".ledger_rows RENAME TO gone")
	_, stateUnread := first.Status(ctx, child)
	exec(t, pool, "ALTER TABLE "+schema+".gone RENAME TO ledger_rows")
	exec(t, pool, "ALTER TABLE "+schema+".ledger_entries RENAME TO gone")
	_, childUnread := first.Status(ctx, child)
	sub, err := first.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	for range sub.Events() {
	}
	exec(t, pool, "ALTER TABLE "+schema+".gone RENAME TO ledger_entries")
	restore, refusedClose := refuse(t, pool, schema, "session_id = '"+string(child)+"'")
	closeErr := first.Close(ctx, id)
	if !eventually(refusedClose) {
		t.Fatal("the close was not written")
	}
	restore()
	closed := eventually(func() bool {
		_, err := first.Status(ctx, child)
		return errors.Is(err, session.ErrNotFound)
	})
	exec(t, pool, "ALTER TABLE "+schema+".ledger_sessions ADD CONSTRAINT refused CHECK (owner <> 'refused') NOT VALID")
	cfg.Addr = "refused"
	refused := start(t, cfg)

	// Act
	_, createRefused := refused.CreateSession(ctx, engine.CreateSession{})
	spare, err := first.CreateSession(ctx, engine.CreateSession{})
	if err == nil {
		err = first.Cancel(ctx, spare)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !eventually(func() bool {
		head, err := first.Head(ctx, spare)
		return err == nil && head == 3
	}) {
		t.Fatal("the spare session did not suspend")
	}
	pool.Close()
	cfg.Addr = "proc"
	gone := start(t, cfg)
	errs := map[string]error{
		"the status of a child whose state is unreadable": stateUnread, "the status of an unreadable child": childUnread, "follow an unreadable log": sub.Err(),
		"create as a refused owner": createRefused,
		"recover":                   gone.Recover(ctx), "delete": gone.Delete(ctx, id),
	}
	_, errs["create"] = gone.CreateSession(ctx, engine.CreateSession{})

	// Assert
	if closeErr != nil || !closed {
		t.Fatalf("close %v, child closed %v; want the session and its child closed", closeErr, closed)
	}
	for name, err := range errs {
		if err == nil || errors.Is(err, session.ErrNotFound) {
			t.Errorf("%s: %v; want the ledger's error", name, err)
		}
	}
}

// TestEngine_shutdownWaitsForItsSessionsUntilItsDeadline: a shutdown whose
// context ends while a step runs on returns the context's error.
func TestEngine_shutdownWaitsForItsSessionsUntilItsDeadline(t *testing.T) {
	t.Parallel()
	// Arrange
	started, hold := make(chan struct{}), make(chan struct{})
	stuck := tacklr.NewTool(tacklr.ToolConfig{Name: "stuck", Handler: func(context.Context) (string, error) {
		close(started)
		<-hold
		return "", nil
	}})
	e := start(t, engine.Config{
		Agent:  tacklr.AgentOptions{Model: testkit.ScriptedModel(t, testkit.CallThenAnswer("stuck", `{}`)), MaxWindowSize: 8192, Tools: []*tacklr.Tool{stuck}},
		Ledger: memory.New(), Addr: "proc",
	})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, engine.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-started
	deadline, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()

	// Act
	err = e.Shutdown(deadline)
	close(hold)

	// Assert
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown %v; want its deadline", err)
	}
}
