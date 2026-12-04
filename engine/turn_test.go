package engine_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// agent is an agent of model with tools.
func agent(model tacklr.Model, tools ...*tacklr.Tool) tacklr.AgentOptions {
	return tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: tools}
}

// engineOf is an engine over a memory ledger that runs a with jobs.
func engineOf(t *testing.T, a tacklr.AgentOptions, jobs map[string]session.JobHandler) *engine.Engine {
	t.Helper()
	return start(t, engine.Config{Agent: a, Jobs: jobs, Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc"})
}

func create(t *testing.T, e *engine.Engine, req session.CreateSession) session.ID {
	t.Helper()
	id, err := e.CreateSession(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// subscribe follows the session from its head.
func subscribe(t *testing.T, e *engine.Engine, id session.ID) session.Subscription {
	t.Helper()
	head, err := e.Head(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := e.Subscribe(t.Context(), id, head)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Close() })
	return sub
}

// turn subscribes from the session's head, sends wake, and returns the
// events until the turn ends.
func turn(t *testing.T, e *engine.Engine, id session.ID, wake func() error) []session.Event {
	t.Helper()
	sub := subscribe(t, e, id)
	if err := wake(); err != nil {
		t.Fatal(err)
	}
	return untilEnd(t, sub)
}

// prompt is a turn of the prompt text.
func prompt(t *testing.T, e *engine.Engine, id session.ID, text string) []session.Event {
	t.Helper()
	return turn(t, e, id, func() error { return e.Prompt(t.Context(), id, session.Prompt{Text: text}) })
}

// untilEnd reads sub until the turn completes, parks or fails, and returns
// every event it read.
func untilEnd(t *testing.T, sub session.Subscription) []session.Event {
	t.Helper()
	var got []session.Event
	until(t, sub, func(ev session.Event) bool {
		got = append(got, ev)
		return ev.Type == session.EventComplete || ev.Type == session.EventInterrupt || ev.Type == session.EventError
	})
	return got
}

func last(evs []session.Event) session.Event {
	if len(evs) == 0 {
		return session.Event{}
	}
	return evs[len(evs)-1]
}

// results are the contents of the tool results in evs, in order.
func results(evs []session.Event) []string {
	var out []string
	for _, ev := range evs {
		if ev.Type == session.EventToolResult {
			out = append(out, ev.Content)
		}
	}
	return out
}

// schedule is a tool that starts the job name on task, and with wait
// waits on it.
func schedule(tool, name string, wait bool) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{Name: tool, Handler: func(ctx context.Context, cc *tacklr.CallContext) (string, error) {
		job, err := cc.Schedule(ctx, tacklr.JobRequest{Name: name, Task: "q3", Wait: wait})
		return job.ID, err
	}})
}

// TestEngine_aCancelStopsTheStepThatRuns: a cancel stops the model
// request or the tool that runs, the turn fails as cancelled, and the
// session runs the next prompt.
func TestEngine_aCancelStopsTheStepThatRuns(t *testing.T) {
	t.Parallel()
	// Arrange
	started := make(chan struct{}, 1)
	block := tacklr.NewTool(tacklr.ToolConfig{Name: "block", Handler: func(ctx context.Context) (string, error) {
		started <- struct{}{}
		<-ctx.Done()
		return "", ctx.Err()
	}})
	model := testkit.HTTPModel(t, func(ctx context.Context, msgs []*message.Message, _ []string, ch chan<- tacklr.LLMResponseChunk) {
		switch testkit.LastMessage(msgs).Content {
		case "hello":
			ch <- testkit.Text("hi")
		case "think":
			started <- struct{}{}
			<-ctx.Done()
		default:
			ch <- testkit.Calls(testkit.Call("b1", "block", `{}`))
		}
	})
	e := engineOf(t, agent(model, block), nil)
	ctx := t.Context()
	id := create(t, e, session.CreateSession{})
	cancelled := func(text string) session.Event {
		return last(turn(t, e, id, func() error {
			if err := e.Prompt(ctx, id, session.Prompt{Text: text}); err != nil {
				return err
			}
			<-started
			return e.Cancel(ctx, id)
		}))
	}

	// Act
	tool, request := cancelled("wait"), cancelled("think")
	next := last(prompt(t, e, id, "hello"))

	// Assert
	for name, ev := range map[string]session.Event{"tool": tool, "model request": request} {
		if ev.FailKind != session.FailCancelled {
			t.Errorf("after cancelling the %s: %+v; want the turn failed as cancelled", name, ev)
		}
	}
	if next.Type != session.EventComplete {
		t.Fatalf("next turn %+v; want it answered", next)
	}
}

// TestEngine_theSessionsJobsAreListedWhileTheyRun: a session's running
// specialist and worker are its jobs, with their kinds, and its finished
// turn ends once they did.
func TestEngine_theSessionsJobsAreListedWhileTheyRun(t *testing.T) {
	t.Parallel()
	// Arrange
	release := make(chan struct{})
	let := sync.OnceFunc(func() { close(release) })
	t.Cleanup(let)
	running := make(chan struct{}, 2)
	wait := func() {
		running <- struct{}{}
		<-release
	}
	model := testkit.HTTPModel(t, func(_ context.Context, msgs []*message.Message, _ []string, ch chan<- tacklr.LLMResponseChunk) {
		switch testkit.LastMessage(msgs).Content {
		case "child-task":
			wait()
			ch <- testkit.Text("child-done")
		case "go":
			ch <- testkit.Calls(
				testkit.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"child-task","block":false}`),
				testkit.Call("ci1", "start", `{}`),
			)
		default:
			ch <- testkit.Text("waiting")
		}
	})
	a := agent(model, schedule("start", "ci", false))
	a.Specialists = []*tacklr.Specialist{{Name: "researcher", Model: model}}
	e := engineOf(t, a, map[string]session.JobHandler{"ci": func(context.Context, string) (string, error) {
		wait()
		return "built", nil
	}})
	ctx := t.Context()
	id := create(t, e, session.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-running
	<-running

	// Act
	jobs, err := e.Jobs(ctx, id)
	let()
	end := last(untilEnd(t, sub))

	// Assert
	kinds := map[string]session.State{}
	for _, j := range jobs {
		kinds[j.Kind] = j.State
	}
	if err != nil || len(jobs) != 2 || kinds[session.KindSpecialist] != session.Running || kinds[session.KindWorker] != session.Running {
		t.Fatalf("jobs %+v %v; want the running specialist and worker", jobs, err)
	}
	if end.Type != session.EventComplete {
		t.Fatalf("end %+v; want the turn to end once its jobs did", end)
	}
}

// TestEngine_aWorkerSessionRunsItsTaskAsItsJob: a session of a worker runs
// the worker on its prompt and ends its turn with the output. A worker no
// one registered fails the turn, naming it.
func TestEngine_aWorkerSessionRunsItsTaskAsItsJob(t *testing.T) {
	t.Parallel()
	// Arrange
	e := engineOf(t, agent(testkit.ScriptedModel(t, nil)), map[string]session.JobHandler{
		"ci": func(_ context.Context, task string) (string, error) { return "built " + task, nil },
	})
	ci, nightly := create(t, e, session.CreateSession{Worker: "ci"}), create(t, e, session.CreateSession{Worker: "nightly"})

	// Act
	built := last(prompt(t, e, ci, "main"))
	st, err := e.Status(t.Context(), ci)
	failed := last(prompt(t, e, nightly, "main"))

	// Assert
	if built.Type != session.EventComplete || err != nil || st.Result != "built main" || st.Kind != session.KindWorker || st.Specialist != "ci" {
		t.Fatalf("end %+v, status %+v %v; want the worker's output", built, st, err)
	}
	if failed.Type != session.EventError || !strings.Contains(failed.Fail, "nightly") {
		t.Fatalf("the unknown worker's turn %+v; want it failed naming it", failed)
	}
}

// TestEngine_aSessionTheDeploymentCannotRunFailsItsTurn: a specialist no
// one registered, a session with no tenant, and MCP servers the deployment
// cannot reach each fail the turn, naming why.
func TestEngine_aSessionTheDeploymentCannotRunFailsItsTurn(t *testing.T) {
	t.Parallel()
	// Arrange
	a := agent(testkit.ScriptedModel(t, func([]*message.Message) tacklr.LLMResponseChunk { return testkit.Text("hi") }))
	a.SessionScope = func(_ context.Context, id string) (brain.Scope, error) {
		if strings.HasPrefix(id, "unscoped-") {
			return brain.Scope{}, errors.New("no tenant for " + id)
		}
		return brain.Scope{}, nil
	}
	e := engineOf(t, a, nil)
	end := func(req session.CreateSession) session.Event {
		t.Helper()
		return last(prompt(t, e, create(t, e, req), "go"))
	}

	// Act
	ends := map[string]session.Event{
		"nobody":    end(session.CreateSession{Specialist: "nobody"}),
		"no tenant": end(session.CreateSession{SessionID: session.ID("unscoped-" + uuid.NewString())}),
		"MCP":       end(session.CreateSession{MCPServers: []session.MCPServer{{Name: "remote", Type: "http", URL: "http://127.0.0.1:1/mcp"}}}),
	}

	// Assert
	for name, ev := range ends {
		if ev.Type != session.EventError || !strings.Contains(ev.Fail, name) {
			t.Errorf("the turn of %s: %+v; want it failed naming why", name, ev)
		}
	}
}

// TestEngine_aToolSeesItsSessionAndThePromptsCredentials: a tool sees its
// session and the credentials its prompt came with.
func TestEngine_aToolSeesItsSessionAndThePromptsCredentials(t *testing.T) {
	t.Parallel()
	// Arrange
	creds := tacklr.NewTool(tacklr.ToolConfig{Name: "creds", Access: tacklr.ToolReadAccess, Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		var got []string
		for _, b := range cc.Bindings() {
			got = append(got, b.Alias()+":"+b.Auth.Token)
		}
		return cc.SessionID() + " " + strings.Join(got, ","), nil
	}})
	e := engineOf(t, agent(testkit.ScriptedModel(t, testkit.CallThenAnswer("creds", `{}`)), creds), nil)
	id := create(t, e, session.CreateSession{})
	auth := session.AuthContext{Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "docs"}, Auth: mount.Credential{Token: "tok"}}}}

	// Act
	evs := turn(t, e, id, func() error { return e.Prompt(t.Context(), id, session.Prompt{Text: "read", Auth: auth}) })

	// Assert
	if got := results(evs); !slices.Equal(got, []string{string(id) + " docs:tok"}) {
		t.Fatalf("tool results %q (end %+v); want the session and the prompt's Drive credential", got, last(evs))
	}
}

// TestEngine_aCloseForgetsTheSessionsMessagesAndEndsItForGood: a closed
// session forgets the messages it saved, is not found, by its engine or
// another, takes no prompt, and closes again without an error.
func TestEngine_aCloseForgetsTheSessionsMessagesAndEndsItForGood(t *testing.T) {
	t.Parallel()
	// Arrange
	var mu sync.Mutex
	var forgot []string
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithAudit(func(_ context.Context, ev brain.AuditEvent) error {
		if ev.Op == brain.AuditSessionDelete {
			mu.Lock()
			forgot = append(forgot, ev.SessionID)
			mu.Unlock()
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	ns, err := brain.ParseNamespace("org", "acme")
	if err != nil {
		t.Fatal(err)
	}
	a := agent(testkit.ScriptedModel(t, func([]*message.Message) tacklr.LLMResponseChunk { return testkit.Text("hi") }))
	a.Brain, a.SearchNamespace = eng, ns
	cfg := engine.Config{Agent: a, Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc"}
	e := start(t, cfg)
	ctx := t.Context()
	id := create(t, e, session.CreateSession{})
	prompt(t, e, id, "hello")

	// Act
	closeErr := e.Close(ctx, id)
	gone := eventually(func() bool {
		mu.Lock()
		defer mu.Unlock()
		_, err := e.Status(ctx, id)
		return len(forgot) > 0 && errors.Is(err, session.ErrNotFound)
	})
	promptErr := e.Prompt(ctx, id, session.Prompt{Text: "more"})
	again := e.Close(ctx, id)
	stopErr := e.Shutdown(ctx)
	cfg.Addr = "other"
	_, read := start(t, cfg).Status(ctx, id)

	// Assert
	mu.Lock()
	defer mu.Unlock()
	if closeErr != nil || !gone || !slices.Equal(forgot, []string{string(id)}) {
		t.Fatalf("close %v, gone %v, brain deletes %v; want the session gone and its messages forgotten", closeErr, gone, forgot)
	}
	if !errors.Is(promptErr, session.ErrNotFound) || again != nil || stopErr != nil || !errors.Is(read, session.ErrNotFound) {
		t.Fatalf("a prompt after close %v, a second close %v, read by another engine %v %v; want not found, the close safe to repeat, and not found", promptErr, again, read, stopErr)
	}
}

// TestEngine_refusesABadRequest: a session that is a specialist and a
// worker, and state JSON cannot hold, are invalid.
func TestEngine_refusesABadRequest(t *testing.T) {
	t.Parallel()
	// Arrange
	e := engineOf(t, agent(testkit.ScriptedModel(t, nil)), nil)
	ctx := t.Context()
	id := create(t, e, session.CreateSession{})
	bad := map[string]any{"f": func() {}}

	// Act
	_, both := e.CreateSession(ctx, session.CreateSession{Specialist: "a", Worker: "b"})
	_, badState := e.CreateSession(ctx, session.CreateSession{State: bad})
	invalid := map[string]error{
		"a specialist that is also a worker": both,
		"a create's bad state":               badState,
		"a prompt's bad state":               e.Prompt(ctx, id, session.Prompt{Text: "x", State: bad}),
		"a resume's bad state":               e.Resume(ctx, id, session.Resume{State: bad}),
	}

	// Assert
	for name, err := range invalid {
		if !errors.Is(err, session.ErrInvalid) {
			t.Errorf("%s: %v; want invalid", name, err)
		}
	}
}
