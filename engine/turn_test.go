package engine_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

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

// engineOf is an engine over a memory ledger that runs a.
func engineOf(t *testing.T, a tacklr.AgentOptions) *engine.Engine {
	t.Helper()
	return start(t, engine.Config{Agent: a, Ledger: memory.New(), Sealer: sealer(t), Addr: "proc"})
}

func create(t *testing.T, e *engine.Engine, req engine.CreateSession) session.ID {
	t.Helper()
	id, err := e.CreateSession(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// subscribe follows the session from its head.
func subscribe(t *testing.T, e *engine.Engine, id session.ID) *engine.Subscription {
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
	return turn(t, e, id, func() error { return e.Prompt(t.Context(), id, engine.Prompt{Text: text}) })
}

// untilEnd reads sub until the turn completes, parks or fails, and returns
// every event it read.
func untilEnd(t *testing.T, sub *engine.Subscription) []session.Event {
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
	model := testkit.HTTPModel(t, func(ctx context.Context, msgs []*message.Message, _ []string, ch chan<- testkit.Chunk) {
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
	e := engineOf(t, agent(model, block))
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	cancelled := func(text string) session.Event {
		return last(turn(t, e, id, func() error {
			if err := e.Prompt(ctx, id, engine.Prompt{Text: text}); err != nil {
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
		if failKind(ev) != session.FailCancelled {
			t.Errorf("after cancelling the %s: %+v; want the turn failed as cancelled", name, ev)
		}
	}
	if next.Type != session.EventComplete {
		t.Fatalf("next turn %+v; want it answered", next)
	}
}

// TestEngine_theSessionsJobsAreListedWhileTheyRun: a session's running
// model specialist and Run specialist are its jobs, and its finished turn
// ends once they did.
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
	model := testkit.HTTPModel(t, func(_ context.Context, msgs []*message.Message, _ []string, ch chan<- testkit.Chunk) {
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
	a.Specialists = []*tacklr.Specialist{{Name: "researcher", Model: model}, {Name: "ci", Run: func(context.Context, string) (string, error) {
		wait()
		return "built", nil
	}}}
	e := engineOf(t, a)
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-running
	<-running

	// Act
	jobs, err := e.Jobs(ctx, id)
	let()
	end := last(untilEnd(t, sub))

	// Assert
	var names []string
	for _, j := range jobs {
		names = append(names, j.Name)
	}
	if err != nil || !slices.Equal(names, []string{"researcher", "ci"}) {
		t.Fatalf("jobs %+v %v; want the running specialist and the Run specialist", jobs, err)
	}
	if end.Type != session.EventComplete {
		t.Fatalf("end %+v; want the turn to end once its jobs did", end)
	}
}

// TestEngine_aRunSpecialistsSessionRunsItOnEachPrompt: a session of a Run
// specialist runs it on its prompt and ends its turn with the output, or
// its failure.
func TestEngine_aRunSpecialistsSessionRunsItOnEachPrompt(t *testing.T) {
	t.Parallel()
	// Arrange
	a := agent(testkit.ScriptedModel(t, nil))
	a.Specialists = []*tacklr.Specialist{{Name: "ci", Run: func(_ context.Context, task string) (string, error) {
		if task == "broken" {
			return "", errors.New("the build broke")
		}
		return "built " + task, nil
	}}}
	e := engineOf(t, a)
	ci := create(t, e, engine.CreateSession{Specialist: "ci"})

	// Act
	built := last(prompt(t, e, ci, "main"))
	st, err := e.Status(t.Context(), ci)
	failed := last(prompt(t, e, ci, "broken"))

	// Assert
	if built.Type != session.EventComplete || err != nil || st.Result != "built main" || st.Specialist != "ci" {
		t.Fatalf("end %+v, status %+v %v; want the specialist's output", built, st, err)
	}
	if failed.Type != session.EventError || !strings.Contains(failed.Content, "the build broke") {
		t.Fatalf("the failing turn %+v; want it failed with the error", failed)
	}
}

// TestEngine_aTurnTheHarnessRefusesFails: a session the host's
// SessionScope has no tenant for, and a prompt the model cannot read,
// each fail the turn, naming why.
func TestEngine_aTurnTheHarnessRefusesFails(t *testing.T) {
	t.Parallel()
	// Arrange
	a := agent(testkit.TextHTTPModel(t, nil))
	a.SessionScope = func(_ context.Context, id string) (brain.Scope, error) {
		if id == "unscoped" {
			return brain.Scope{}, errors.New("no tenant for " + id)
		}
		return brain.Scope{}, nil
	}
	e := engineOf(t, a)
	image := &message.Message{Role: message.RoleUser, ContentParts: []message.ContentPart{{
		Type: message.ContentTypeInputImage, FileData: &message.FileData{MIMEType: "image/png"},
	}}}
	id := create(t, e, engine.CreateSession{})

	// Act
	unscoped := last(prompt(t, e, create(t, e, engine.CreateSession{SessionID: "unscoped"}), "go"))
	unreadable := last(turn(t, e, id, func() error { return e.Prompt(t.Context(), id, engine.Prompt{UserMessage: image}) }))

	// Assert
	for want, end := range map[string]session.Event{"no tenant for unscoped": unscoped, "image/png": unreadable} {
		if end.Type != session.EventError || !strings.Contains(end.Content, want) {
			t.Errorf("the turn ended %+v; want it failed naming %q", end, want)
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
	e := engineOf(t, agent(testkit.ScriptedModel(t, testkit.CallThenAnswer("creds", `{}`)), creds))
	id := create(t, e, engine.CreateSession{})
	auth := session.AuthContext{Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "docs"}, Auth: mount.Credential{Token: "tok"}}}}

	// Act
	evs := turn(t, e, id, func() error { return e.Prompt(t.Context(), id, engine.Prompt{Text: "read", Auth: auth}) })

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
		if ev.Op == brain.AuditErase {
			mu.Lock()
			forgot = append(forgot, ev.Namespace.String())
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
	a := agent(testkit.ScriptedModel(t, func([]*message.Message) testkit.Chunk { return testkit.Text("hi") }))
	a.Brain, a.SearchNamespace = eng, ns
	cfg := engine.Config{Agent: a, Ledger: memory.New(), Sealer: sealer(t), Addr: "proc"}
	e := start(t, cfg)
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	prompt(t, e, id, "hello")

	// Act
	closeErr := e.Close(ctx, id)
	gone := eventually(func() bool {
		mu.Lock()
		defer mu.Unlock()
		_, err := e.Status(ctx, id)
		return len(forgot) > 0 && errors.Is(err, session.ErrNotFound)
	})
	promptErr := e.Prompt(ctx, id, engine.Prompt{Text: "more"})
	again := e.Close(ctx, id)
	stopErr := e.Shutdown(ctx)
	cfg.Addr = "other"
	_, read := start(t, cfg).Status(ctx, id)

	// Assert
	mu.Lock()
	defer mu.Unlock()
	if closeErr != nil || !gone || !slices.Equal(forgot, []string{ns.ForSession(string(id)).String()}) {
		t.Fatalf("close %v, gone %v, brain deletes %v; want the session gone and its messages forgotten", closeErr, gone, forgot)
	}
	if !errors.Is(promptErr, session.ErrNotFound) || again != nil || stopErr != nil || !errors.Is(read, session.ErrNotFound) {
		t.Fatalf("a prompt after close %v, a second close %v, read by another engine %v %v; want not found, the close safe to repeat, and not found", promptErr, again, read, stopErr)
	}
}

// TestEngine_refusesABadRequest: state JSON cannot hold or with an empty
// key, a specialist the agent does not have, and MCP servers an agent
// with no MCP client cannot reach are invalid.
func TestEngine_refusesABadRequest(t *testing.T) {
	t.Parallel()
	// Arrange
	e := engineOf(t, agent(testkit.ScriptedModel(t, nil)))
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	bad := map[string]any{"f": func() {}}
	servers := []session.MCPServer{{Name: "remote", Type: session.MCPHTTP, URL: "http://127.0.0.1:1/mcp"}}

	// Act
	_, badState := e.CreateSession(ctx, engine.CreateSession{State: bad})
	_, nobody := e.CreateSession(ctx, engine.CreateSession{Specialist: "nobody"})
	_, mcpCreate := e.CreateSession(ctx, engine.CreateSession{MCPServers: servers})
	invalid := map[string]error{
		"a create's bad state":          badState,
		"a create's unknown specialist": nobody,
		"a create's MCP servers":        mcpCreate,
		"a prompt's MCP servers":        e.Prompt(ctx, id, engine.Prompt{Text: "x", MCPServers: servers}),
		"a prompt's state with no key":  e.Prompt(ctx, id, engine.Prompt{Text: "x", State: map[string]any{"": 1}}),
		"a prompt's bad state":          e.Prompt(ctx, id, engine.Prompt{Text: "x", State: bad}),
		"a resume's bad state":          e.Resume(ctx, id, engine.Resume{State: bad}),
	}

	// Assert
	for name, err := range invalid {
		if !errors.Is(err, tacklr.ErrInvalid) {
			t.Errorf("%s: %v; want invalid", name, err)
		}
	}
}

// TestEngine_aSpecialistsResultIsKeptInTheBrain: the result of a model
// specialist a call waited on is kept as an Episode once the turn's step
// is logged.
func TestEngine_aSpecialistsResultIsKeptInTheBrain(t *testing.T) {
	t.Parallel()
	// Arrange
	const token = "unique-episode-token"
	knowledge, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithKinds(tacklr.EpisodeKinds()...))
	if err != nil {
		t.Fatal(err)
	}
	ns := brain.Namespace{{Name: "org", Value: "acme"}}
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		switch last := testkit.LastMessage(msgs); {
		case last.Content == "look":
			return testkit.Text(token)
		case last.Role == message.RoleTool:
			return testkit.Text("done")
		}
		return testkit.Calls(testkit.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"look","block":true}`))
	})
	a := agent(model)
	a.Brain, a.SearchNamespace = knowledge, ns
	a.Specialists = []*tacklr.Specialist{{Name: "researcher", Model: model}}
	e := engineOf(t, a)
	id := create(t, e, engine.CreateSession{})

	// Act
	end := last(prompt(t, e, id, "go"))
	page, err := knowledge.Search(t.Context(), brain.Scope{Namespace: ns}, brain.SearchRequest{Query: token, Kind: tacklr.KindEpisode})

	// Assert
	if end.Type != session.EventComplete || err != nil {
		t.Fatalf("end %+v, search %v; want the turn answered", end, err)
	}
	if hits := slices.Collect(page.Results.Objects()); len(hits) != 1 {
		t.Fatalf("episodes %+v; want the specialist's result kept once", hits)
	}
}
