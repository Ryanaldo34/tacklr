package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// TestNew_refusesAConfigWithoutALedgerARegistryOrAnAddress: an engine
// needs a ledger, a registry for its agent hosts, and its own address.
func TestNew_refusesAConfigWithoutALedgerARegistryOrAnAddress(t *testing.T) {
	t.Parallel()
	full := engine.Config{Ledger: memory.New(), Registry: registry.New(registry.Config{}), Addr: "proc"}
	for name, cfg := range map[string]engine.Config{
		"no ledger":   {Registry: full.Registry, Addr: full.Addr},
		"no registry": {Ledger: full.Ledger, Addr: full.Addr},
		"no address":  {Ledger: full.Ledger, Registry: full.Registry},
	} {
		if _, err := engine.New(cfg); err == nil {
			t.Errorf("an engine with %s was made", name)
		}
	}
}

// TestEngine_closingASessionStopsItsJobs: a session closed while a job of
// its runs stops the job and is not found; a specialist whose task ended
// takes no prompt.
func TestEngine_closingASessionStopsItsJobs(t *testing.T) {
	t.Parallel()
	// Arrange
	buildStarted, buildStopped := make(chan struct{}), make(chan struct{})
	tools := map[string]func(registrytest.Call){
		"start": queue("build", func(c registrytest.Call) agenthost.End {
			close(buildStarted)
			for {
				if e, err := c.Recv(); err != nil || e.Type == agenthost.TypeJobCancel {
					break
				}
			}
			close(buildStopped)
			return agenthost.End{}
		}),
		"spawn_specialist": func(c registrytest.Call) {
			var child agenthost.Child
			_, err := c.Ask("", agenthost.TypeChildrenSpawn, agenthost.Spawn{Specialist: "quick", Task: "quick"}, &child)
			_, _ = c.End(agenthost.End{Output: fmt.Sprintf("Specialist %s started", child.ID), Error: errorOf(err)})
		},
	}
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch openaitest.LastMessage(msgs).Content {
		case "quick":
			return openaitest.Text("quick-done")
		case "go":
			return openaitest.Calls(
				openaitest.Call("sp1", "spawn_specialist", `{}`),
				openaitest.Call("c1", "start", `{}`))
		}
		return openaitest.Fail(http.StatusBadRequest, "model down")
	})
	m := registrytest.Manifest("spawn_specialist", "start")
	m.Agents[0].Specialists = []string{"quick"}
	m.Specialists = []agenthost.Specialist{{Name: "quick", Model: "main"}}
	e, _ := hosted(t, model, m, registrytest.Tools{Tools: tools})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, session.Create{})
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
	results := map[string]string{}
	failed := until(t, sub, func(ev session.Event) bool {
		if ev.Type == session.EventToolResult {
			results[ev.MessageID] = ev.Content
		}
		return ev.Type == session.EventError
	})
	quickID, _, _ := strings.Cut(strings.TrimPrefix(results["sp1"], "Specialist "), " ")
	<-buildStarted
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventDelivered && ev.Job == quickID })
	promptEnded := e.Prompt(ctx, session.ID(quickID), session.Prompt{Text: "more"})

	// Act
	closeErr := e.Close(ctx, id)
	<-buildStopped
	_, gone := e.Status(ctx, id)

	// Assert
	if !strings.Contains(failed.Content, "model down") || !errors.Is(promptEnded, ledger.ErrNotFound) {
		t.Fatalf("turn %+v, a prompt to the ended specialist %v; want the turn failed with its jobs running, and not found", failed, promptEnded)
	}
	if closeErr != nil || !errors.Is(gone, ledger.ErrNotFound) {
		t.Fatalf("close %v, the session %v; want it closed", closeErr, gone)
	}
}

// TestEngine_deleteErasesAClosedTree: closing a session closes the sessions
// created under it. A closed session is not found, by its engine and by
// another one that reads its log, takes no prompt, and closes again
// without an error. Deleting its tree erases it and the sessions created
// under it, and ends their subscribers. An unknown session, or parent, is
// not found.
func TestEngine_deleteErasesAClosedTree(t *testing.T) {
	t.Parallel()
	// Arrange
	cfg := engine.Config{Ledger: memory.New(), Addr: "proc-a"}
	e, reg := hostedWith(t, cfg, openaitest.ScriptedURL(t, func([]*message.Message) openaitest.Chunk { return openaitest.Text("hi") }), registrytest.Manifest(), registrytest.Tools{})
	ctx := t.Context()
	root, err := e.CreateSession(ctx, session.Create{})
	if err != nil {
		t.Fatal(err)
	}
	child, err := e.CreateSession(ctx, session.Create{Parent: root})
	if err != nil {
		t.Fatal(err)
	}
	sub, childSub := subscribe(t, e, root), subscribe(t, e, child)
	if err := e.Close(ctx, root); err != nil {
		t.Fatal(err)
	}
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventEnded })
	until(t, childSub, func(ev session.Event) bool { return ev.Type == session.EventEnded })
	_, closed := e.Status(ctx, root)
	promptErr := e.Prompt(ctx, root, session.Prompt{Text: "more"})
	again := e.Close(ctx, root)
	cfg.Addr, cfg.Registry = "proc-b", reg
	other := start(t, cfg)
	_, read := other.Status(ctx, root)

	// Act
	deleteErr := e.Delete(ctx, root)
	for range sub.Events() {
	}
	for range childSub.Events() {
	}
	_, childErr := other.Status(ctx, child)
	_, orphan := e.CreateSession(ctx, session.Create{Parent: "nope"})
	_, subscribe := e.Subscribe(ctx, "nope", 0)
	_, jobs := e.Jobs(ctx, "nope")
	_, status := e.Status(ctx, "nope")
	unknown := map[string]error{
		"a close": e.Close(ctx, "nope"), "a renewal": e.Renewed(ctx, "nope", "crm"), "a prompt": e.Prompt(ctx, "nope", session.Prompt{Text: "hi"}),
		"a status": status, "a subscribe": subscribe, "its jobs": jobs, "a child of it": orphan,
	}

	// Assert
	if !errors.Is(closed, ledger.ErrNotFound) || !errors.Is(read, ledger.ErrNotFound) || !errors.Is(promptErr, ledger.ErrNotFound) || again != nil {
		t.Fatalf("the closed session %v, read by another engine %v, a prompt %v, a second close %v; want not found thrice, and the close safe to repeat", closed, read, promptErr, again)
	}
	if deleteErr != nil || !errors.Is(sub.Err(), ledger.ErrNotFound) || !errors.Is(childSub.Err(), ledger.ErrNotFound) || !errors.Is(childErr, ledger.ErrNotFound) {
		t.Fatalf("delete %v, its subscribers %v and %v, then its child %v; want the tree gone, and its subscribers ended", deleteErr, sub.Err(), childSub.Err(), childErr)
	}
	for name, err := range unknown {
		if !errors.Is(err, ledger.ErrNotFound) {
			t.Errorf("%s of an unknown session %v; want not found", name, err)
		}
	}
}

// TestEngine_aLogItCannotReadIsNotRun: a session whose log the engine did
// not write is not run: a prompt, a status and a subscriber fail with the decode error of its state, a wake in its
// mailbox, a row of its State or of a kind it does not know, or an event, and so does a page of its
// events; a log with no state is not found, nor are the events of a
// session that is not there.
func TestEngine_aLogItCannotReadIsNotRun(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	ctx := t.Context()
	state := func(value string) ledger.Entry {
		return ledger.Entry{Kind: "step", Changes: []ledger.RowChange{{Row: ledger.Row{Kind: "engine", Value: json.RawMessage(value)}}}}
	}
	idle := state(`{"sessionId":"s","next":{"kind":"take","block":true}}`)
	row := idle
	row.Changes = append(row.Changes, ledger.RowChange{Row: ledger.Row{Kind: "message", Key: "0", Value: json.RawMessage(`1`)}})
	kind := idle
	kind.Changes = append(kind.Changes, ledger.RowChange{Row: ledger.Row{Kind: "bogus", Value: json.RawMessage(`1`)}})
	logs := map[session.ID][]ledger.Entry{
		"state": {state(`1`)},
		"wake":  {idle, {Kind: "wake", Value: json.RawMessage(`1`)}},
		"row":   {row},
		"kind":  {kind},
		"event": {idle, {Kind: "event", Value: json.RawMessage(`1`)}},
		"empty": nil,
	}
	for id, entries := range logs {
		if _, err := L.Append(ctx, ledger.Write{ID: id, Create: &ledger.Session{Root: id, Owner: "proc"}, Entries: entries}); err != nil {
			t.Fatal(err)
		}
	}
	e, _ := hostedWith(t, engine.Config{Ledger: L}, openaitest.ScriptedURL(t, nil), registrytest.Manifest(), registrytest.Tools{})

	// Act
	_, stateStatus := e.Status(ctx, "state")
	_, wakeStatus := e.Status(ctx, "wake")
	_, emptyStatus := e.Status(ctx, "empty")
	sub, err := e.Subscribe(ctx, "event", 0)
	if err != nil {
		t.Fatal(err)
	}
	for range sub.Events() {
	}
	_, eventsErr := e.Events(ctx, "event", 0, 0)
	unreadable := map[string]error{
		"a page of its events":  eventsErr,
		"a status of its state": stateStatus, "a status of its mailbox": wakeStatus,
		"a prompt of its state": e.Prompt(ctx, "state", session.Prompt{Text: "go"}), "a prompt of its mailbox": e.Prompt(ctx, "wake", session.Prompt{Text: "go"}),
		"a prompt of its State": e.Prompt(ctx, "row", session.Prompt{Text: "go"}), "a prompt of a row it does not know": e.Prompt(ctx, "kind", session.Prompt{Text: "go"}),
		"a subscriber": sub.Err(),
	}

	// Assert
	for name, err := range unreadable {
		if err == nil || errors.Is(err, ledger.ErrNotFound) || !strings.Contains(err.Error(), "session ") {
			t.Errorf("%s: %v; want the decode error naming the session", name, err)
		}
	}
	_, noEvents := e.Events(ctx, "nobody", 0, 0)
	if !errors.Is(emptyStatus, ledger.ErrNotFound) || !errors.Is(e.Prompt(ctx, "empty", session.Prompt{Text: "go"}), ledger.ErrNotFound) || !errors.Is(noEvents, ledger.ErrNotFound) {
		t.Fatalf("a log with no state: status %v; want not found", emptyStatus)
	}
}

// TestEngine_shutdownWaitsForItsSessionsUntilItsContextEnds: a shutdown
// whose context ended while a step runs on returns the context's error,
// and the engine takes no more wakes.
func TestEngine_shutdownWaitsForItsSessionsUntilItsContextEnds(t *testing.T) {
	t.Parallel()
	// Arrange
	started, hold := make(chan struct{}), make(chan struct{})
	appending := sync.OnceFunc(func() { close(started) })
	L := refusing(func(_ session.ID, e ledger.Entry) bool {
		if e.Kind == "call" {
			appending()
			<-hold
		}
		return false
	})
	e, _ := hostedWith(t, engine.Config{Ledger: L}, openaitest.ScriptedURL(t, openaitest.CallThenAnswer("stuck", `{}`)), registrytest.Manifest("stuck"), registrytest.Tools{Tools: map[string]func(registrytest.Call){
		"stuck": func(c registrytest.Call) { _, _ = c.End(agenthost.End{}) },
	}})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, session.Create{})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-started
	ended, cancel := context.WithCancel(ctx)
	cancel()

	// Act
	err = e.Shutdown(ended)
	close(hold)
	promptErr := e.Prompt(ctx, id, session.Prompt{Text: "more"})

	// Assert
	if !errors.Is(err, context.Canceled) || promptErr == nil || !strings.Contains(promptErr.Error(), "shut down") {
		t.Fatalf("shutdown %v, then a prompt %v; want its context's error, then the prompt refused", err, promptErr)
	}
}
