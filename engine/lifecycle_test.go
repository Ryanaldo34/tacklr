package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// TestNew_refusesAConfigWithoutItsStoresItsAddressOrAnAgentItCanRun: an
// engine needs a ledger, a secret storage, its own address, and an agent
// that passes its checks at boot.
func TestNew_refusesAConfigWithoutItsStoresItsAddressOrAnAgentItCanRun(t *testing.T) {
	t.Parallel()
	agent := tacklr.AgentOptions{Model: testkit.ScriptedModel(t, nil), MaxWindowSize: 8192}
	full := engine.Config{Agent: agent, Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc"}
	badTools := agent
	badTools.AllowTools = []string{"nope"}
	for name, cfg := range map[string]engine.Config{
		"no ledger":       {Agent: agent, Secrets: full.Secrets, Addr: full.Addr},
		"no secrets":      {Agent: agent, Ledger: full.Ledger, Addr: full.Addr},
		"no address":      {Agent: agent, Ledger: full.Ledger, Secrets: full.Secrets},
		"no model":        {Ledger: full.Ledger, Secrets: full.Secrets, Addr: full.Addr},
		"an unknown tool": {Agent: badTools, Ledger: full.Ledger, Secrets: full.Secrets, Addr: full.Addr},
	} {
		if _, err := engine.New(t.Context(), cfg); err == nil {
			t.Errorf("an engine with %s was made", name)
		}
	}
}

// TestEngine_aClosedSessionStopsAndClosesItsJobs: a job's session that
// ended takes no prompt and closes on its own close. A session closed while
// a job of its runs stops the job, and the job's session ends closed.
func TestEngine_aClosedSessionStopsAndClosesItsJobs(t *testing.T) {
	t.Parallel()
	// Arrange
	buildStarted, buildStopped := make(chan struct{}), make(chan struct{})
	startBuild := tacklr.NewTool(tacklr.ToolConfig{Name: "start", Handler: func(ctx context.Context, cc *tacklr.CallContext) (string, error) {
		job, err := cc.Schedule(ctx, tacklr.JobRequest{Name: "build", Task: "b"})
		return job.ID, err
	}})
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
	agent.Specialists = []*tacklr.Specialist{{Name: "quick", Model: model}, {Name: "build", Run: func(ctx context.Context, _ string) (string, error) {
		close(buildStarted)
		<-ctx.Done()
		close(buildStopped)
		return "", ctx.Err()
	}}}
	L := memory.New()
	e := start(t, engine.Config{Agent: agent, Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc"})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, engine.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	quick := session.ID(tacklr.ChildID(string(id), "quick", "sp1"))
	build := session.ID(tacklr.ChildID(string(id), "build", "c1"))
	sub, err := e.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	failed := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventError })
	<-buildStarted
	quickEnded := eventually(func() bool {
		st, err := e.Status(ctx, quick)
		return err == nil && st.State == engine.Complete
	})
	delivered := eventually(func() bool {
		jobs, err := e.Jobs(ctx, id)
		return err == nil && !slices.ContainsFunc(jobs, func(j tacklr.Job) bool { return j.ID == string(quick) })
	})
	read, readErr := start(t, engine.Config{Agent: agent, Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "reader"}).Status(ctx, quick)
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
	buildGone := eventually(func() bool {
		_, err := e.Status(ctx, build)
		return errors.Is(err, session.ErrNotFound)
	})
	_, gone := e.Status(ctx, id)

	// Assert
	if !delivered || readErr != nil || read.State != engine.Complete {
		t.Fatalf("its end delivered %v, read by another engine %+v %v; want it delivered and complete", delivered, read, readErr)
	}
	if !strings.Contains(failed.Fail, "model down") || !quickEnded {
		t.Fatalf("turn %+v, the specialist ended %v; want the turn failed with its jobs running and the specialist done", failed, quickEnded)
	}
	if !errors.Is(promptEnded, session.ErrNotFound) || closeEnded != nil || !errors.Is(quickGone, session.ErrNotFound) {
		t.Fatalf("a prompt to the ended job %v, its close %v, then %v; want not found, closed, not found", promptEnded, closeEnded, quickGone)
	}
	if closeErr != nil || !buildGone || !errors.Is(gone, session.ErrNotFound) {
		t.Fatalf("close %v, the job closed %v, the session %v; want both closed", closeErr, buildGone, gone)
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
		Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc-a",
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
		"a close": e.Close(ctx, "nope"), "a resume": e.Resume(ctx, "nope", engine.Resume{}), "a cancel": e.Cancel(ctx, "nope"),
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
// or mailbox it cannot read, or that has no state; a prompt to one fails;
// and a subscription to one whose events it cannot read ends with the
// error.
func TestEngine_aLogItCannotReadIsNotRun(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	ctx := t.Context()
	state := json.RawMessage(`{"Next":{"kind":"take","block":true}}`)
	step := func(rows ...ledger.Row) ledger.Entry {
		changes := []ledger.RowChange{{Row: ledger.Row{Kind: "engine", Value: state}}}
		for _, r := range rows {
			changes = append(changes, ledger.RowChange{Row: r})
		}
		return ledger.Entry{Kind: "step", Value: json.RawMessage(`{}`), Changes: changes}
	}
	logs := map[session.ID][]ledger.Entry{
		"bad state":  {{Kind: "step", Value: json.RawMessage(`{}`), Changes: []ledger.RowChange{{Row: ledger.Row{Kind: "engine", Value: json.RawMessage(`1`)}}}}},
		"bad call":   {step(ledger.Row{Kind: "call", Key: "0", Value: json.RawMessage(`1`)})},
		"bad row":    {step(ledger.Row{Kind: "unknown", Key: "k", Value: json.RawMessage(`1`)})},
		"bad wake":   {step(), {Kind: "wake", Value: json.RawMessage(`1`)}},
		"bad event":  {step(), {Kind: "event", Value: json.RawMessage(`1`)}},
		"never made": {},
	}
	for id, entries := range logs {
		if err := L.Create(ctx, ledger.Session{ID: id, Root: id, Owner: "proc"}, entries); err != nil {
			t.Fatal(err)
		}
	}
	e := start(t, engine.Config{Agent: tacklr.AgentOptions{Model: testkit.ScriptedModel(t, nil), MaxWindowSize: 8192}, Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc"})

	// Act
	recoverErr := e.Recover(ctx)
	promptErr := e.Prompt(ctx, "bad row", engine.Prompt{Text: "go"})
	sub, subErr := e.Subscribe(ctx, "bad event", 0)
	if subErr != nil {
		t.Fatal(subErr)
	}
	for range sub.Events() {
	}

	// Assert
	for _, id := range []string{"bad state", "bad call", "bad row", "bad wake", "never made"} {
		if recoverErr == nil || !strings.Contains(recoverErr.Error(), id) {
			t.Errorf("recover %v; want it to name %s", recoverErr, id)
		}
	}
	if promptErr == nil || sub.Err() == nil {
		t.Errorf("prompt %v, subscription %v; want both failed", promptErr, sub.Err())
	}
}

// TestEngine_aStepThatFailsOnTheNetworkRunsAgain: a model request refused
// once runs again after a backoff and the turn goes on; a cancel during the
// backoff stops the turn.
func TestEngine_aStepThatFailsOnTheNetworkRunsAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	var blips, downs atomic.Int32
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		switch testkit.LastMessage(msgs).Content {
		case "blip":
			if blips.Add(1) == 1 {
				return testkit.Fail(http.StatusBadRequest, `{"error":{"code":"content_filter"}}`)
			}
			return testkit.Text("back")
		}
		downs.Add(1)
		return testkit.Fail(http.StatusBadRequest, `{"error":{"code":"content_filter"}}`)
	})
	cfg := engine.Config{Agent: tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc"}
	quick := start(t, cfg)
	slow := startWithBackoff(t, cfg, time.Hour)
	ctx := t.Context()
	turn := func(e *engine.Engine, text string, then func(id session.ID)) session.Event {
		t.Helper()
		id, err := e.CreateSession(ctx, engine.CreateSession{})
		if err != nil {
			t.Fatal(err)
		}
		sub, err := e.Subscribe(ctx, id, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Prompt(ctx, id, engine.Prompt{Text: text}); err != nil {
			t.Fatal(err)
		}
		then(id)
		return until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete || ev.Type == session.EventError })
	}

	// Act
	back := turn(quick, "blip", func(session.ID) {})
	stopped := turn(slow, "down", func(id session.ID) {
		eventually(func() bool { return downs.Load() > 0 })
		if err := slow.Cancel(ctx, id); err != nil {
			t.Fatal(err)
		}
	})

	// Assert
	if back.Type != session.EventComplete || blips.Load() != 2 {
		t.Fatalf("end %+v after %d requests; want the turn ended on the second", back, blips.Load())
	}
	if stopped.FailKind != session.FailCancelled || downs.Load() != 1 {
		t.Fatalf("end %+v after %d requests; want the turn cancelled during its backoff", stopped, downs.Load())
	}
}

// TestEngine_aSessionGoesOnOnceItsCredentialsCanBeReadAgain: while the
// secret storage is down, a prompt, an answer or a create with MCP
// credentials is refused, and the step
// that reads the session's credentials stops the run; once it is back, the
// run goes on from its log and the turn ends. A close is delivered while
// the session's credentials cannot be deleted.
func TestEngine_aSessionGoesOnOnceItsCredentialsCanBeReadAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	db, pool, schema := pgLedger(t)
	sealer, err := session.NewAESGCM(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	inferring, release := make(chan struct{}), make(chan struct{})
	var requests atomic.Int32
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		if requests.Add(1) == 1 {
			close(inferring)
			<-release
		}
		return testkit.CallThenAnswer("lookup", `{}`)(msgs)
	})
	lookup := tacklr.NewTool(tacklr.ToolConfig{Name: "lookup", Handler: func(context.Context) (string, error) { return "42", nil }})
	e := start(t, engine.Config{
		Agent:  tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{lookup}},
		Ledger: memory.New(), Secrets: &session.SealedSecrets{Store: db, Sealer: sealer}, Addr: "proc",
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
	<-inferring
	table := schema + ".ledger_secrets"
	exec(t, pool, "ALTER TABLE "+table+" RENAME TO gone")
	auth := session.AuthContext{Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "docs"}, Auth: mount.Credential{Token: "tok"}}}}
	prompt := e.Prompt(ctx, id, engine.Prompt{Text: "steer", Auth: auth})
	answer := e.Resume(ctx, id, engine.Resume{Auth: auth})
	_, create := e.CreateSession(ctx, engine.CreateSession{MCPServers: []session.MCPServer{{Type: session.MCPHTTP, Name: "kb", URL: "http://kb", Headers: []session.MCPHeader{{Name: "Authorization", Value: "Bearer kb"}}}}})
	exec(t, pool, "ALTER TABLE "+schema+".gone RENAME TO ledger_secrets")
	tx, err := pool.Begin(ctx)
	if err == nil {
		_, err = tx.Exec(ctx, "LOCK TABLE "+table+" IN ACCESS EXCLUSIVE MODE")
	}
	if err != nil {
		t.Fatal(err)
	}

	// Act
	close(release)
	reading := eventually(func() bool {
		var n int
		err := pool.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE $1", `%"`+schema+`".ledger_secrets%`).Scan(&n)
		return err == nil && n > 0
	})
	_, err = tx.Exec(ctx, "ALTER TABLE "+table+" RENAME TO gone")
	if err == nil {
		err = tx.Commit(ctx)
	}
	if err != nil {
		t.Fatal(err)
	}
	stopped, _ := e.Status(ctx, id)
	exec(t, pool, "ALTER TABLE "+schema+".gone RENAME TO ledger_secrets")
	end := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete || ev.Type == session.EventError })
	exec(t, pool, "ALTER TABLE "+table+" RENAME TO gone")
	closeErr := e.Close(ctx, id)
	_, closed := e.Status(ctx, id)

	// Assert
	if prompt == nil || answer == nil || create == nil || !reading || stopped.State != engine.Running {
		t.Fatalf("prompt %v, answer %v, create %v, a step read the credentials %v, then %+v; want all three refused and the turn running", prompt, answer, create, reading, stopped)
	}
	if end.Type != session.EventComplete {
		t.Fatalf("end %+v; want the turn ended", end)
	}
	if closeErr != nil || !errors.Is(closed, session.ErrNotFound) {
		t.Fatalf("close %v, then %v; want the session closed though its credentials could not be deleted", closeErr, closed)
	}
}

// TestEngine_reportsALedgerItCannotUse: an engine whose log entries or
// State rows are gone cannot read a session's status or follow its log; a session closes
// though the ledger refuses its child's close; an engine whose address the
// ledger refuses as an owner cannot create a session; and one whose ledger
// is gone cannot recover, create or delete.
func TestEngine_reportsALedgerItCannotUse(t *testing.T) {
	t.Parallel()
	// Arrange
	L, pool, schema := pgLedger(t)
	cfg := engine.Config{Agent: tacklr.AgentOptions{Model: testkit.ScriptedModel(t, nil), MaxWindowSize: 8192}, Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc"}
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
	restore := refuse(t, pool, schema, "session_id = '"+string(child)+"'")
	closeErr := first.Close(ctx, id)
	closed := eventually(func() bool {
		_, err := first.Status(ctx, id)
		return errors.Is(err, session.ErrNotFound)
	})
	restore()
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
		t.Fatalf("close %v, closed %v; want the session closed though its child's close was refused", closeErr, closed)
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
		Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc",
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
