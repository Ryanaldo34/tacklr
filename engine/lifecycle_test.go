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
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
)

// TestNew_refusesAConfigWithoutItsStoresItsAddressOrAnAgentItCanRun: an
// engine needs a ledger, its own address, and an agent
// that passes its checks at boot.
func TestNew_refusesAConfigWithoutItsStoresItsAddressOrAnAgentItCanRun(t *testing.T) {
	t.Parallel()
	agent := tacklr.AgentOptions{Model: openaitest.ScriptedModel(t, nil), MaxWindowSize: 8192}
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
	startBuild := queue("start", "build", func(ctx context.Context, _ *tacklr.JobContext) (string, error) {
		close(buildStarted)
		<-ctx.Done()
		close(buildStopped)
		return "", ctx.Err()
	})
	model := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		switch openaitest.LastMessage(msgs).Content {
		case "quick":
			return openaitest.Text("quick-done")
		case "go":
			return openaitest.Calls(
				openaitest.Call("sp1", "spawn_specialist", `{"specialist":"quick","task_description_and_context":"quick","block":false}`),
				openaitest.Call("c1", "start", `{}`))
		}
		return openaitest.Fail(http.StatusBadRequest, "model down")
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
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventDelivered && ev.Job == quickID })
	jobs, jobsErr := e.Jobs(ctx, id)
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
	if jobsErr != nil || slices.ContainsFunc(jobs, func(j tacklr.Job) bool { return j.ID == quickID }) || readErr != nil || read.State != engine.Complete {
		t.Fatalf("jobs %+v %v, the specialist read by another engine %+v %v; want it delivered and complete", jobs, jobsErr, read, readErr)
	}
	if !strings.Contains(failed.Content, "model down") {
		t.Fatalf("turn %+v; want the turn failed with its jobs running", failed)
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
	forgot := make(chan string, 2)
	flaky := func(_ context.Context, id string) (brain.Scope, error) {
		mu.Lock()
		defer mu.Unlock()
		if forgets[id]++; forgets[id] == 1 {
			return brain.Scope{}, errors.New("no scope yet")
		}
		forgot <- id
		return brain.Scope{Namespace: ns}, nil
	}
	cfg := engine.Config{
		Agent:  tacklr.AgentOptions{Model: openaitest.ScriptedModel(t, func([]*message.Message) openaitest.Chunk { return openaitest.Text("hi") }), MaxWindowSize: 8192, Brain: knowledge, SearchNamespace: ns, SessionScope: flaky},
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
	sub := subscribe(t, e, root)
	if err := e.Close(ctx, child); err != nil {
		t.Fatal(err)
	}
	<-forgot
	if err := e.Close(ctx, root); err != nil {
		t.Fatal(err)
	}
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventEnded })
	<-forgot
	_, closed := e.Status(ctx, root)
	sub.Close()
	for range sub.Events() {
	}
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
	if sub.Err() != nil || !errors.Is(closed, session.ErrNotFound) || !errors.Is(read, session.ErrNotFound) {
		t.Fatalf("closed subscription %v, the session %v, read by another engine %v; want no error, not found, not found", sub.Err(), closed, read)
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

// TestEngine_aLogItCannotReadIsNotRun: a session whose state is not one
// the engine wrote is not run: Recover names it, and a prompt and a status
// fail with its decode error.
func TestEngine_aLogItCannotReadIsNotRun(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	ctx := t.Context()
	corrupt := ledger.Entry{Kind: "step", Changes: []session.RowChange{{Row: session.Row{Kind: "engine", Value: json.RawMessage(`1`)}}}}
	if _, err := L.Append(ctx, ledger.Write{ID: "bad", Create: &ledger.Session{Root: "bad", Owner: "proc"}, Entries: []ledger.Entry{corrupt}}); err != nil {
		t.Fatal(err)
	}
	e := start(t, engine.Config{Agent: tacklr.AgentOptions{Model: openaitest.ScriptedModel(t, nil), MaxWindowSize: 8192}, Ledger: L, Addr: "proc"})

	// Act
	recoverErr := e.Recover(ctx)
	promptErr := e.Prompt(ctx, "bad", engine.Prompt{Text: "go"})
	_, statusErr := e.Status(ctx, "bad")

	// Assert
	for name, err := range map[string]error{"recover": recoverErr, "a prompt": promptErr, "a status": statusErr} {
		if err == nil || errors.Is(err, session.ErrNotFound) || !strings.Contains(err.Error(), "session bad") {
			t.Errorf("%s: %v; want the decode error naming the session", name, err)
		}
	}
}

// TestEngine_shutdownWaitsForItsSessionsUntilItsDeadline: a shutdown whose
// context ended while a step runs on returns the context's error.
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
		Agent:  tacklr.AgentOptions{Model: openaitest.ScriptedModel(t, openaitest.CallThenAnswer("stuck", `{}`)), MaxWindowSize: 8192, Tools: []*tacklr.Tool{stuck}},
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
	ended, cancel := context.WithCancel(ctx)
	cancel()

	// Act
	err = e.Shutdown(ended)
	close(hold)

	// Assert
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown %v; want its deadline", err)
	}
}
