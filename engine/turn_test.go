package engine_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
		return ev.Type == session.EventComplete || ev.Type == session.EventAsk || ev.Type == session.EventError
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

// TestEngine_aPromptsAutoApproveOutlivesARestart: a prompt that turns
// auto-approve on runs a call its middleware would ask for, and the
// session keeps it on an engine that recovers it, until a prompt turns it
// off.
func TestEngine_aPromptsAutoApproveOutlivesARestart(t *testing.T) {
	t.Parallel()
	// Arrange
	deploy := tacklr.NewTool(tacklr.ToolConfig{Name: "deploy", Middleware: []tacklr.Middleware{tacklr.UnlessAutoApprove(tacklr.AskPermission)}, Handler: func(context.Context) (string, error) { return "deployed", nil }})
	a := agent(testkit.ScriptedModel(t, testkit.CallThenAnswer("deploy", `{}`)), deploy)
	cfg := engine.Config{Agent: a, Ledger: memory.New(), Sealer: sealer(t), Addr: "proc"}
	first := start(t, cfg)
	ctx := t.Context()
	id := create(t, first, engine.CreateSession{})
	auto := func(e *engine.Engine, on *bool) []session.Event {
		return turn(t, e, id, func() error { return e.Prompt(ctx, id, engine.Prompt{Text: "ship", AutoApprove: on}) })
	}
	approved := auto(first, new(true))
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	// Act
	second := start(t, cfg)
	recoverErr := second.Recover(ctx)
	kept, statusErr := second.Status(ctx, id)
	again := auto(second, nil)
	off := auto(second, new(false))

	// Assert
	if recoverErr != nil || statusErr != nil || !kept.AutoApprove || last(approved).Type != session.EventComplete || last(again).Type != session.EventComplete {
		t.Fatalf("recover %v, status %+v %v, turns ended %v then %v; want both deploys run without asking", recoverErr, kept, statusErr, last(approved), last(again))
	}
	if ask := last(off).Ask; ask == nil || ask.Permission.Tool != "deploy" {
		t.Fatalf("with auto-approve off the turn ended %+v, want it asking to deploy", last(off))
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
// key, a specialist the agent does not have, MCP servers an agent with no
// MCP client cannot reach, and an answer to no ask are invalid.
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
		"an answer to no ask":           e.Resume(ctx, id, engine.Resume{CallID: "nope", Answer: session.Answer{Text: "x"}}),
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

// expiring is an agent whose model calls read and count at once, then
// answers done. read logs its visit, a side effect, then reads the docs
// folder, and fails with expired unless its token is "fresh", once its
// source renewed the token as "renewed"; reads counts read's runs, visits
// its visits, and counts count's.
func expiring(t *testing.T, expired error) (a tacklr.AgentOptions, reads, visits, counts *atomic.Int32) {
	t.Helper()
	reads, visits, counts = new(atomic.Int32), new(atomic.Int32), new(atomic.Int32)
	read := tacklr.NewTool(tacklr.ToolConfig{Name: "read", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		reads.Add(1)
		if _, err := tacklr.SideEffect(cc, "visit", tacklr.Retry{}, func(context.Context, string) (int32, error) { return visits.Add(1), nil }); err != nil {
			return "", err
		}
		if b := cc.Bindings(); b[0].Auth.Token != "fresh" {
			b[0].Auth.Token = "renewed"
			cc.Renewed(b[0])
			return "", expired
		}
		return "read", nil
	}})
	count := tacklr.NewTool(tacklr.ToolConfig{Name: "count", Handler: func(context.Context) (string, error) {
		counts.Add(1)
		return "counted", nil
	}})
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		if testkit.LastMessage(msgs).Role == message.RoleTool {
			return testkit.Text("done")
		}
		return testkit.Calls(testkit.Call("c1", "read", `{}`), testkit.Call("c2", "count", `{}`))
	})
	return agent(model, read, count), reads, visits, counts
}

// waitsForCredentials prompts the session with the stale docs token, and
// returns once the session waits for new credentials, with its expired
// event.
func waitsForCredentials(t *testing.T, e *engine.Engine, id session.ID) session.Event {
	t.Helper()
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, engine.Prompt{Text: "go", Auth: auth("stale")}); err != nil {
		t.Fatal(err)
	}
	return until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventExpired })
}

// TestEngine_aSessionWaitsForCredentialsThatExpired: a call whose tool
// ends with the user's credentials expired does not fail the turn: the
// session logs that it waits for them, and its status shows what. A
// resume that brings new credentials for the provider runs the call again,
// which gets back the side effect it logged before the wait; the call
// that ran keeps its result.
func TestEngine_aSessionWaitsForCredentialsThatExpired(t *testing.T) {
	t.Parallel()
	// Arrange
	want := &mount.Expired{Providers: []string{mount.ProviderGoogleDrive}, Folders: []string{"docs"}}
	a, reads, visits, counts := expiring(t, want)
	e := engineOf(t, a)
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	expired := waitsForCredentials(t, e, id)
	waiting, statusErr := e.Status(ctx, id)
	sub := subscribe(t, e, id)

	// Act
	resumeErr := e.Resume(ctx, id, engine.Resume{Auth: auth("fresh")})
	end := untilEnd(t, sub)

	// Assert
	if !reflect.DeepEqual(expired.Expired, want) || statusErr != nil || waiting.State != engine.Running || !reflect.DeepEqual(waiting.Expired, want) {
		t.Fatalf("expired %+v, status %+v %v; want the drive folder named, and the session running", expired.Expired, waiting, statusErr)
	}
	if resumeErr != nil || last(end).Type != session.EventComplete || !slices.Equal(results(end), []string{"read"}) || reads.Load() != 2 || visits.Load() != 1 || counts.Load() != 1 {
		t.Fatalf("resume %v, then %+v, read %d times, visited %d, count %d; want read run again and the turn complete, visit and count run once", resumeErr, last(end), reads.Load(), visits.Load(), counts.Load())
	}
}

// TestEngine_aSessionComesBackWaitingForCredentials: a session that waits
// for credentials when its engine stops waits for them on the engine that
// recovers it, which runs no step until they come; the token the expired
// call renewed is sealed with the session.
func TestEngine_aSessionComesBackWaitingForCredentials(t *testing.T) {
	t.Parallel()
	// Arrange
	a, reads, _, _ := expiring(t, fmt.Errorf("read: %w", tacklr.ErrAuthExpired))
	cfg := engine.Config{Agent: a, Ledger: memory.New(), Sealer: sealer(t), Addr: "proc"}
	first := start(t, cfg)
	ctx := t.Context()
	id := create(t, first, engine.CreateSession{})
	waitsForCredentials(t, first, id)
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	// Act
	second := start(t, cfg)
	recoverErr := second.Recover(ctx)
	waiting, statusErr := second.Status(ctx, id)
	rec, err := cfg.Ledger.Session(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	kept, openErr := session.OpenSecrets(ctx, cfg.Sealer, id, rec.Secrets)

	// Assert
	if recoverErr != nil || statusErr != nil || waiting.State != engine.Running || !reflect.DeepEqual(waiting.Expired, &mount.Expired{}) || reads.Load() != 1 {
		t.Fatalf("recover %v, status %+v %v, read %d times; want the session waiting with read run once", recoverErr, waiting, statusErr, reads.Load())
	}
	if openErr != nil || len(kept.Auth.Bindings) != 1 || kept.Auth.Bindings[0].Auth.Token != "renewed" {
		t.Fatalf("sealed %+v %v; want the renewed token kept", kept, openErr)
	}
}

// TestEngine_aCancelOrACloseEndsAWaitForCredentials: a cancel fails the
// turn that waits for credentials as cancelled; a close closes the
// session.
func TestEngine_aCancelOrACloseEndsAWaitForCredentials(t *testing.T) {
	t.Parallel()
	cancelled := func(st engine.Status, err error) bool {
		return err == nil && st.State == engine.Failed && st.Result == context.Canceled.Error()
	}
	closed := func(_ engine.Status, err error) bool { return errors.Is(err, session.ErrNotFound) }
	for name, tc := range map[string]struct {
		stop    func(*engine.Engine, context.Context, session.ID) error
		settled func(engine.Status, error) bool
	}{
		"a cancel": {(*engine.Engine).Cancel, cancelled},
		"a close":  {(*engine.Engine).Close, closed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			a, _, _, _ := expiring(t, fmt.Errorf("read: %w", tacklr.ErrAuthExpired))
			e := engineOf(t, a)
			ctx := t.Context()
			id := create(t, e, engine.CreateSession{})
			waitsForCredentials(t, e, id)

			// Act
			stopErr := tc.stop(e, ctx, id)
			settled := eventually(func() bool { return tc.settled(e.Status(ctx, id)) })

			// Assert
			if stopErr != nil || !settled {
				t.Fatalf("%s %v, settled %v; want the wait ended", name, stopErr, settled)
			}
		})
	}
}

// TestEngine_aTokenACallRenewedGoesToTheSessionsNextCalls: the token a
// call's source refreshed is sealed with the session's credentials, and
// the session's next call gets it.
func TestEngine_aTokenACallRenewedGoesToTheSessionsNextCalls(t *testing.T) {
	t.Parallel()
	// Arrange
	var seen []string
	var mu sync.Mutex
	syncer := tacklr.NewTool(tacklr.ToolConfig{Name: "sync", AllowParallel: new(false), Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		b := cc.Bindings()[0]
		mu.Lock()
		seen = append(seen, b.Auth.Token)
		mu.Unlock()
		b.Auth.Token = "renewed"
		cc.Renewed(b)
		return "synced", nil
	}})
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		if len(testkit.ToolResults(msgs)) < 2 {
			return testkit.Calls(testkit.Call(fmt.Sprintf("s%d", len(testkit.ToolResults(msgs))), "sync", `{}`))
		}
		return testkit.Text("done")
	})
	L, seal := memory.New(), sealer(t)
	e := start(t, engine.Config{Agent: agent(model, syncer), Ledger: L, Sealer: seal, Addr: "proc"})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})

	// Act
	end := last(turn(t, e, id, func() error { return e.Prompt(ctx, id, engine.Prompt{Text: "go", Auth: auth("original")}) }))
	rec, err := L.Session(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	kept, openErr := session.OpenSecrets(ctx, seal, id, rec.Secrets)

	// Assert
	if end.Type != session.EventComplete || !slices.Equal(seen, []string{"original", "renewed"}) {
		t.Fatalf("end %+v, tokens %v; want the second call to get the renewed token", end, seen)
	}
	if openErr != nil || len(kept.Auth.Bindings) != 1 || kept.Auth.Bindings[0].Auth.Token != "renewed" {
		t.Fatalf("sealed %+v %v; want the renewed token kept", kept, openErr)
	}
}
