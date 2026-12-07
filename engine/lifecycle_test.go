package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/mcp"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
)

// TestNew_refusesAConfigWithoutALedgerAnAddressOrAnAgentItCanRun: an
// engine needs a ledger, its own address, and an agent that passes its
// checks at boot: an MCP server that names a credential needs the host's
// Credentials.
func TestNew_refusesAConfigWithoutALedgerAnAddressOrAnAgentItCanRun(t *testing.T) {
	t.Parallel()
	agent := tacklr.AgentOptions{Model: openaitest.ScriptedModel(t, nil), MaxWindowSize: 8192}
	full := engine.Config{Agent: agent, Ledger: memory.New(), Addr: "proc"}
	credentialed := agent
	credentialed.MCP, credentialed.MCPConfigs = mcp.Client{}, []session.MCPServer{{Name: "kb", Type: session.MCPHTTP, URL: "http://127.0.0.1:1/mcp", Credential: "Authorization"}}
	for name, cfg := range map[string]engine.Config{
		"no ledger":  {Agent: agent, Addr: full.Addr},
		"no address": {Agent: agent, Ledger: full.Ledger},
		"no model":   {Ledger: full.Ledger, Addr: full.Addr},
		"an MCP server's credential and no Credentials": {Agent: credentialed, Ledger: full.Ledger, Addr: full.Addr},
	} {
		if _, err := engine.New(t.Context(), cfg); err == nil {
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
	e, _ := hosted(t, model, tacklr.AgentHost{
		Tools:       []*tacklr.Tool{startBuild},
		Agents:      []tacklr.HostedAgent{{Name: "support", Default: true, Model: "main", Tools: []string{"start"}, Specialists: []string{"quick"}}},
		Specialists: []tacklr.HostedSpecialist{{Name: "quick", Model: "main"}},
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
	promptEnded := e.Prompt(ctx, session.ID(quickID), engine.Prompt{Text: "more"})

	// Act
	closeErr := e.Close(ctx, id)
	<-buildStopped
	_, gone := e.Status(ctx, id)

	// Assert
	if !strings.Contains(failed.Content, "model down") || !errors.Is(promptEnded, session.ErrNotFound) {
		t.Fatalf("turn %+v, a prompt to the ended specialist %v; want the turn failed with its jobs running, and not found", failed, promptEnded)
	}
	if closeErr != nil || !errors.Is(gone, session.ErrNotFound) {
		t.Fatalf("close %v, the session %v; want it closed", closeErr, gone)
	}
}

// TestEngine_deleteErasesAClosedTree: a closed session is not found, by its
// engine and by another one that reads its log, takes no prompt, and
// closes again without an error; a close that cannot forget the session's
// messages at first forgets them once it can. Deleting its tree erases it
// and the sessions created under it, and ends its subscriber. An unknown
// session, or parent, is not found.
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
		if forgets[id]++; forgets[id] <= 2 {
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
	promptErr := e.Prompt(ctx, root, engine.Prompt{Text: "more"})
	again := e.Close(ctx, root)
	cfg.Addr = "proc-b"
	other := start(t, cfg)
	_, read := other.Status(ctx, root)

	// Act
	deleteErr := e.Delete(ctx, root)
	for range sub.Events() {
	}
	_, childErr := other.Status(ctx, child)
	_, orphan := e.CreateSession(ctx, engine.CreateSession{Parent: "nope"})
	_, subscribe := e.Subscribe(ctx, "nope", 0)
	_, jobs := e.Jobs(ctx, "nope")
	_, status := e.Status(ctx, "nope")
	unknown := map[string]error{
		"a close": e.Close(ctx, "nope"), "a renewal": e.Renewed(ctx, "nope", "crm"), "a prompt": e.Prompt(ctx, "nope", engine.Prompt{Text: "hi"}),
		"a status": status, "a subscribe": subscribe, "its jobs": jobs, "a child of it": orphan,
	}

	// Assert
	if !errors.Is(closed, session.ErrNotFound) || !errors.Is(read, session.ErrNotFound) || !errors.Is(promptErr, session.ErrNotFound) || again != nil {
		t.Fatalf("the closed session %v, read by another engine %v, a prompt %v, a second close %v; want not found thrice, and the close safe to repeat", closed, read, promptErr, again)
	}
	if deleteErr != nil || !errors.Is(sub.Err(), session.ErrNotFound) || !errors.Is(childErr, session.ErrNotFound) {
		t.Fatalf("delete %v, its subscriber %v, then its child %v; want the tree gone, and its subscriber ended", deleteErr, sub.Err(), childErr)
	}
	for name, err := range unknown {
		if !errors.Is(err, session.ErrNotFound) {
			t.Errorf("%s of an unknown session %v; want not found", name, err)
		}
	}
}

// TestEngine_aLogItCannotReadIsNotRun: a session whose log the engine did
// not write is not run: Recover names it, and a prompt, a status and a
// subscriber fail with the decode error of its state, a wake in its
// mailbox, a row of its State or an event; a log with no state is not
// found.
func TestEngine_aLogItCannotReadIsNotRun(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	ctx := t.Context()
	state := func(value string) ledger.Entry {
		return ledger.Entry{Kind: "step", Changes: []session.RowChange{{Row: session.Row{Kind: "engine", Value: json.RawMessage(value)}}}}
	}
	idle := state(`{"sessionId":"s","next":{"kind":"take","block":true}}`)
	row := idle
	row.Changes = append(row.Changes, session.RowChange{Row: session.Row{Kind: "message", Key: "0", Value: json.RawMessage(`1`)}})
	logs := map[session.ID][]ledger.Entry{
		"state": {state(`1`)},
		"wake":  {idle, {Kind: "wake", Value: json.RawMessage(`1`)}},
		"row":   {row},
		"event": {idle, {Kind: "event", Value: json.RawMessage(`1`)}},
		"empty": nil,
	}
	for id, entries := range logs {
		if _, err := L.Append(ctx, ledger.Write{ID: id, Create: &ledger.Session{Root: id, Owner: "proc"}, Entries: entries}); err != nil {
			t.Fatal(err)
		}
	}
	e := start(t, engine.Config{Agent: tacklr.AgentOptions{Model: openaitest.ScriptedModel(t, nil), MaxWindowSize: 8192}, Ledger: L, Addr: "proc"})

	// Act
	recoverErr := e.Recover(ctx)
	_, stateStatus := e.Status(ctx, "state")
	_, wakeStatus := e.Status(ctx, "wake")
	_, emptyStatus := e.Status(ctx, "empty")
	sub, err := e.Subscribe(ctx, "event", 0)
	if err != nil {
		t.Fatal(err)
	}
	for range sub.Events() {
	}
	unreadable := map[string]error{
		"a status of its state": stateStatus, "a status of its mailbox": wakeStatus,
		"a prompt of its state": e.Prompt(ctx, "state", engine.Prompt{Text: "go"}), "a prompt of its mailbox": e.Prompt(ctx, "wake", engine.Prompt{Text: "go"}),
		"a prompt of its State": e.Prompt(ctx, "row", engine.Prompt{Text: "go"}), "a subscriber": sub.Err(),
	}

	// Assert
	for name, err := range unreadable {
		if err == nil || errors.Is(err, session.ErrNotFound) || !strings.Contains(err.Error(), "session ") {
			t.Errorf("%s: %v; want the decode error naming the session", name, err)
		}
	}
	for _, id := range []string{"state", "wake", "row"} {
		if recoverErr == nil || !strings.Contains(recoverErr.Error(), "session "+id+":") {
			t.Errorf("recover: %v; want it to name session %s", recoverErr, id)
		}
	}
	if !errors.Is(emptyStatus, session.ErrNotFound) || !errors.Is(e.Prompt(ctx, "empty", engine.Prompt{Text: "go"}), session.ErrNotFound) {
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
	promptErr := e.Prompt(ctx, id, engine.Prompt{Text: "more"})

	// Assert
	if !errors.Is(err, context.Canceled) || promptErr == nil || !strings.Contains(promptErr.Error(), "shut down") {
		t.Fatalf("shutdown %v, then a prompt %v; want its context's error, then the prompt refused", err, promptErr)
	}
}
