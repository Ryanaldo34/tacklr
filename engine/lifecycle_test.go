package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/pgtest"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	sessionpg "github.com/ryanaldo34/tacklr/session/postgres"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// TestNew_refusesAConfigWithoutItsStoresOrItsAddress: an engine needs a
// ledger, a secret storage and its own address.
func TestNew_refusesAConfigWithoutItsStoresOrItsAddress(t *testing.T) {
	t.Parallel()
	full := engine.Config{Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc"}
	for name, cfg := range map[string]engine.Config{
		"no ledger":  {Secrets: full.Secrets, Addr: full.Addr},
		"no secrets": {Ledger: full.Ledger, Addr: full.Addr},
		"no address": {Ledger: full.Ledger, Secrets: full.Secrets},
	} {
		if _, err := engine.New(cfg); err == nil {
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
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		switch testkit.LastMessage(msgs).Content {
		case "quick":
			return testkit.Text("quick-done")
		case "go":
			return testkit.Calls(
				testkit.Call("sp1", "spawn_specialist", `{"specialist":"quick","task_description_and_context":"quick","block":false}`),
				testkit.Call("c1", "start", `{}`))
		}
		return testkit.Fail(errors.New("model down"))
	})
	agent := tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{startBuild}}
	agent.Specialists = []*tacklr.Specialist{{Name: "quick", Model: model}}
	L := memory.New()
	e := start(t, engine.Config{Agent: agent, Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc", Jobs: map[string]session.JobHandler{
		"build": func(ctx context.Context, _ string) (string, error) {
			close(buildStarted)
			<-ctx.Done()
			close(buildStopped)
			return "", ctx.Err()
		},
	}})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, session.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	quick := session.ID(tacklr.ChildID(string(id), "quick", "sp1", true))
	build := session.ID(tacklr.ChildID(string(id), "build", "c1", false))
	sub, err := e.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	failed := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventError })
	<-buildStarted
	quickEnded := eventually(func() bool {
		st, err := e.Status(ctx, quick)
		return err == nil && st.State == session.Complete
	})
	delivered := eventually(func() bool {
		last, err := L.Last(ctx, quick, "delivered")
		return err == nil && last.Seq > 0
	})
	read, readErr := start(t, engine.Config{Agent: agent, Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "reader"}).Status(ctx, quick)
	promptEnded := e.Prompt(ctx, quick, session.Prompt{Text: "more"})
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
	if !delivered || readErr != nil || read.State != session.Complete {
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
// jobs; a close that cannot forget the session's messages still closes it.
// Deleting its tree erases it and the sessions created under it. An
// unknown session, or parent, is not found.
func TestEngine_deleteErasesAClosedTree(t *testing.T) {
	t.Parallel()
	// Arrange
	knowledge, err := brain.NewEngine(brain.NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	unscoped := func(context.Context, string) (brain.Scope, error) { return brain.Scope{}, errors.New("no scope") }
	cfg := engine.Config{
		Agent:  tacklr.AgentOptions{Model: testkit.ScriptedModel(t, func([]*message.Message) tacklr.LLMResponseChunk { return testkit.Text("hi") }), MaxWindowSize: 8192, Brain: knowledge, SessionScope: unscoped},
		Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc-a",
	}
	e := start(t, cfg)
	ctx := t.Context()
	root, err := e.CreateSession(ctx, session.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	child, err := e.CreateSession(ctx, session.CreateSession{Parent: root})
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
	running, runningErr := e.Jobs(ctx, root)
	if err := e.Close(ctx, root); err != nil {
		t.Fatal(err)
	}
	closed := eventually(func() bool {
		_, err := e.Status(ctx, root)
		return errors.Is(err, session.ErrNotFound)
	})
	cfg.Addr = "proc-b"
	other := start(t, cfg)
	_, read := other.Status(ctx, root)

	// Act
	deleteErr := e.Delete(ctx, root)
	_, childErr := other.Status(ctx, child)
	_, orphan := e.CreateSession(ctx, session.CreateSession{Parent: "nope"})
	_, head := e.Head(ctx, "nope")
	_, subscribe := e.Subscribe(ctx, "nope", 0)
	_, jobs := e.Jobs(ctx, "nope")
	_, status := e.Status(ctx, "nope")
	unknown := map[string]error{
		"a close": e.Close(ctx, "nope"), "a resume": e.Resume(ctx, "nope", session.Resume{}), "a cancel": e.Cancel(ctx, "nope"),
		"a prompt": e.Prompt(ctx, "nope", session.Prompt{Text: "hi"}), "a status": status,
		"a head": head, "a subscribe": subscribe, "its jobs": jobs, "a child of it": orphan,
	}

	// Assert
	if runningErr != nil || len(running) != 0 {
		t.Fatalf("jobs %v %v; want the closed child not among them", running, runningErr)
	}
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

// TestEngine_aLogItCannotReadOrReplayStopsItsSession: a session whose log is
// not one the engine wrote is not run: one whose first entries cannot be
// read is not recovered, one whose steps the session does not ask for
// again stops without appending, and a job whose parent's log cannot be
// read does not count its end as delivered.
func TestEngine_aLogItCannotReadOrReplayStopsItsSession(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	ctx := t.Context()
	state := func(id session.ID) string {
		raw, err := json.Marshal(map[string]any{"state": map[string]any{"SessionID": id}})
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	prompt := `{"Kind":"prompt","Prompt":{"Text":"hi"}}`
	logs := map[session.ID][]string{
		"diverged":   {"suspend", state("diverged"), "wake", prompt, "infer", `{}`},
		"bad step":   {"suspend", state("bad step"), "wake", prompt, "next", `{"value":"x"}`},
		"bad state":  {"suspend", `{"state":1}`},
		"bad wake":   {"suspend", state("bad wake"), "wake", `1`},
		"bad event":  {"suspend", state("bad event"), "event", `1`},
		"never made": {},
	}
	for id, log := range logs {
		var entries []ledger.Entry
		for i := 0; i < len(log); i += 2 {
			entries = append(entries, ledger.Entry{Kind: ledger.Kind(log[i]), Value: json.RawMessage(log[i+1])})
		}
		if err := L.Create(ctx, ledger.Session{ID: id, Root: id, Owner: ledger.Owner{Addr: "proc"}}, entries); err != nil {
			t.Fatal(err)
		}
	}
	orphan := ledger.Session{ID: "orphan", Root: "bad state", Identity: session.Identity{Parent: "bad state", Task: true}, Owner: ledger.Owner{Addr: "proc"}}
	if err := L.Create(ctx, orphan, []ledger.Entry{
		{Kind: "suspend", Value: json.RawMessage(state("orphan"))},
		{Kind: "end", Value: json.RawMessage(`{"status":{"State":"complete"},"job":{"ID":"orphan"}}`)},
	}); err != nil {
		t.Fatal(err)
	}
	e, err := engine.New(engine.Config{Agent: tacklr.AgentOptions{MaxWindowSize: 8192}, Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc"})
	if err != nil {
		t.Fatal(err)
	}

	// Act
	recoverErr := e.Recover(ctx)
	sub, subErr := e.Subscribe(ctx, "bad event", 0)
	if subErr != nil {
		t.Fatal(subErr)
	}
	for range sub.Events() {
	}
	stopErr := e.Shutdown(ctx)
	delivered, deliveredErr := L.Last(ctx, "orphan", "delivered")

	// Assert
	if deliveredErr != nil || delivered.Seq != 0 {
		t.Errorf("the orphan's end delivered at %d %v; want it not delivered", delivered.Seq, deliveredErr)
	}
	for _, id := range []string{"bad state", "bad wake", "never made"} {
		if recoverErr == nil || !strings.Contains(recoverErr.Error(), id) {
			t.Errorf("recover %v; want it to name %s", recoverErr, id)
		}
	}
	if sub.Err() == nil {
		t.Errorf("a subscription to an event it cannot read ended with no error")
	}
	for _, id := range []session.ID{"diverged", "bad step"} {
		if sess, err := L.Session(ctx, id); stopErr != nil || err != nil || sess.Tail != 3 {
			t.Errorf("%s: stop %v, tail %d %v; want the session stopped with its log as it was", id, stopErr, sess.Tail, err)
		}
	}
}

// TestEngine_aStepThatFailsOnTheNetworkRunsAgain: a model request refused
// once runs again after a backoff and the turn goes on; a cancel during the
// backoff stops the turn.
func TestEngine_aStepThatFailsOnTheNetworkRunsAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	var blips, downs atomic.Int32
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		switch testkit.LastMessage(msgs).Content {
		case "blip":
			if blips.Add(1) == 1 {
				return testkit.Fail(session.ErrModelRefused)
			}
			return testkit.Text("back")
		}
		downs.Add(1)
		return testkit.Fail(session.ErrModelRefused)
	})
	cfg := engine.Config{Agent: tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc", RetryBackoff: time.Millisecond}
	quick := start(t, cfg)
	cfg.RetryBackoff = time.Hour
	slow := start(t, cfg)
	ctx := t.Context()
	turn := func(e *engine.Engine, text string, then func(id session.ID)) session.Event {
		t.Helper()
		id, err := e.CreateSession(ctx, session.CreateSession{})
		if err != nil {
			t.Fatal(err)
		}
		sub, err := e.Subscribe(ctx, id, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Prompt(ctx, id, session.Prompt{Text: text}); err != nil {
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
// secret storage is down, a prompt or an answer is refused, and the step
// that reads the session's credentials stops the run; once it is back, the
// run goes on from its log and the turn ends. A close goes on when the
// session's credentials cannot be deleted.
func TestEngine_aSessionGoesOnOnceItsCredentialsCanBeReadAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	pool, schema := pgSecrets(t)
	db, err := sessionpg.New(pool, sessionpg.Options{Schema: schema})
	if err == nil {
		err = db.Setup(t.Context())
	}
	sealer, sealErr := session.NewAESGCM(bytes.Repeat([]byte{7}, 32))
	if err != nil || sealErr != nil {
		t.Fatal(err, sealErr)
	}
	inferring, release := make(chan struct{}), make(chan struct{})
	var requests atomic.Int32
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		if requests.Add(1) == 1 {
			close(inferring)
			<-release
		}
		return testkit.CallThenAnswer("lookup", `{}`)(msgs)
	})
	lookup := tacklr.NewTool(tacklr.ToolConfig{Name: "lookup", Handler: func(context.Context) (string, error) { return "42", nil }})
	L := memory.New()
	e := start(t, engine.Config{
		Agent:  tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{lookup}},
		Ledger: L, Secrets: db.Secrets(sealer), Addr: "proc", RetryBackoff: 5 * time.Millisecond,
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
	<-inferring
	exec(t, pool, "ALTER TABLE "+schema+".session_secrets RENAME TO gone")

	// Act
	auth := session.AuthContext{Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "docs"}, Auth: mount.Credential{Token: "tok"}}}}
	prompt := e.Prompt(ctx, id, session.Prompt{Text: "steer", Auth: auth})
	answer := e.Resume(ctx, id, session.Resume{Auth: auth})
	close(release)
	stopped := eventually(func() bool {
		now, err := L.Session(ctx, id)
		return err == nil && now.Owner.Token > prompted
	})
	exec(t, pool, "ALTER TABLE "+schema+".gone RENAME TO session_secrets")
	end := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete || ev.Type == session.EventError })
	exec(t, pool, "ALTER TABLE "+schema+".session_secrets RENAME TO gone")
	closeErr := e.Close(ctx, id)
	closed := eventually(func() bool {
		_, err := e.Status(ctx, id)
		return errors.Is(err, session.ErrNotFound)
	})

	// Assert
	if closeErr != nil || !closed {
		t.Fatalf("close %v, closed %v; want the session closed though its credentials could not be deleted", closeErr, closed)
	}
	if prompt == nil || answer == nil || !stopped {
		t.Fatalf("prompt %v, answer %v, the run stopped and read its log again %v; want both refused and the run stopped while the storage is down", prompt, answer, stopped)
	}
	if end.Type != session.EventComplete {
		t.Fatalf("end %+v; want the turn ended", end)
	}
}

// TestEngine_reportsALedgerItCannotUse: an engine whose log entries are
// gone cannot list a session's jobs or follow its log; a session closes
// though the ledger refuses its child's close; an engine whose address the
// ledger refuses as an owner cannot create a session, or take one over to
// prompt it; one whose sessions are gone cannot list jobs; and one whose
// ledger is gone cannot recover, create or delete.
func TestEngine_reportsALedgerItCannotUse(t *testing.T) {
	t.Parallel()
	// Arrange
	L, pool, schema := pgLedger(t)
	cfg := engine.Config{Agent: tacklr.AgentOptions{MaxWindowSize: 8192}, Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc"}
	ctx := t.Context()
	first := start(t, cfg)
	id, err := first.CreateSession(ctx, session.CreateSession{})
	var child session.ID
	if err == nil {
		child, err = first.CreateSession(ctx, session.CreateSession{Parent: id})
	}
	if err == nil {
		err = first.Cancel(ctx, id)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !eventually(func() bool {
		last, err := L.Last(ctx, id, "suspend")
		return err == nil && last.Seq > 1
	}) {
		t.Fatal("the session did not suspend")
	}
	exec(t, pool, "ALTER TABLE "+schema+".ledger_entries RENAME TO gone")
	_, childUnread := first.Jobs(ctx, id)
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
	_, createRefused := refused.CreateSession(ctx, session.CreateSession{})
	takeRefused := refused.Prompt(ctx, id, session.Prompt{Text: "hi"})
	spare, err := first.CreateSession(ctx, session.CreateSession{})
	if err == nil {
		err = first.Cancel(ctx, spare)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !eventually(func() bool {
		last, err := L.Last(ctx, spare, "suspend")
		return err == nil && last.Seq > 1
	}) {
		t.Fatal("the spare session did not suspend")
	}
	pool.Close()
	_, childrenGone := first.Jobs(ctx, spare)
	cfg.Addr = "proc"
	gone := start(t, cfg)
	errs := map[string]error{
		"jobs of an unreadable child": childUnread, "follow an unreadable log": sub.Err(), "jobs without sessions": childrenGone,
		"create as a refused owner": createRefused, "take as a refused owner": takeRefused,
		"recover": gone.Recover(ctx), "delete": gone.Delete(ctx, id),
	}
	_, errs["create"] = gone.CreateSession(ctx, session.CreateSession{})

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
	id, err := e.CreateSession(ctx, session.CreateSession{})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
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

// pgSecrets is a pool of the shared Postgres and a schema of its own for a
// secret storage.
func pgSecrets(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	_, pool, _ := pgLedger(t)
	return pool, pgtest.Schema(t)
}

// TestEngine_aSessionWhoseCheckpointItCannotRestoreFailsItsTurn: a session
// whose checkpoint has a row no harness knows fails its turn.
func TestEngine_aSessionWhoseCheckpointItCannotRestoreFailsItsTurn(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	ctx := t.Context()
	rows := []session.CheckpointChange{{CheckpointEntry: session.CheckpointEntry{Kind: "unknown", Key: "k", Value: []byte(`1`)}}}
	err := L.Create(ctx, ledger.Session{ID: "s", Root: "s", Owner: ledger.Owner{Addr: "proc"}}, []ledger.Entry{
		{Kind: ledger.KindCommit, Value: json.RawMessage(`{}`), Changes: rows},
		{Kind: "suspend", Value: json.RawMessage(`{"state":{"SessionID":"s"}}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	e := start(t, engine.Config{
		Agent:  tacklr.AgentOptions{Model: testkit.ScriptedModel(t, func([]*message.Message) tacklr.LLMResponseChunk { return testkit.Text("hi") }), MaxWindowSize: 8192},
		Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc",
	})
	sub, err := e.Subscribe(ctx, "s", 0)
	if err != nil {
		t.Fatal(err)
	}

	// Act
	err = e.Prompt(ctx, "s", session.Prompt{Text: "go"})
	end := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete || ev.Type == session.EventError })

	// Assert
	if err != nil || end.Type != session.EventError || !strings.Contains(end.Fail, "unknown") {
		t.Fatalf("prompt %v, end %+v; want the turn failed on the row", err, end)
	}
}
