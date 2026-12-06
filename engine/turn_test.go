package engine_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// agent is an agent of m with tools.
func agent(m model.Model, tools ...*tacklr.Tool) tacklr.AgentOptions {
	return tacklr.AgentOptions{Model: m, MaxWindowSize: 8192, Tools: tools}
}

// engineOf is an engine over a memory ledger that runs a.
func engineOf(t *testing.T, a tacklr.AgentOptions) *engine.Engine {
	t.Helper()
	return start(t, engine.Config{Agent: a, Ledger: memory.New(), Addr: "proc"})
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
	t.Cleanup(sub.Close)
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
	model := openaitest.HTTPModel(t, func(ctx context.Context, msgs []*message.Message, _ []string, ch chan<- openaitest.Chunk) {
		switch openaitest.LastMessage(msgs).Content {
		case "hello":
			ch <- openaitest.Text("hi")
		case "think":
			started <- struct{}{}
			<-ctx.Done()
		default:
			ch <- openaitest.Calls(openaitest.Call("b1", "block", `{}`))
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

// TestEngine_aTurnTheHarnessRefusesFails: a session the host's
// SessionScope has no tenant for, and a prompt the model cannot read,
// each fail the turn, naming why.
func TestEngine_aTurnTheHarnessRefusesFails(t *testing.T) {
	t.Parallel()
	// Arrange
	a := agent(openaitest.TextHTTPModel(t, nil))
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

// TestEngine_aToolSeesItsSessionAndThePromptsMounts: a tool sees its
// session, the root of its tree, and the folders its prompt mounts.
func TestEngine_aToolSeesItsSessionAndThePromptsMounts(t *testing.T) {
	t.Parallel()
	// Arrange
	mounts := tacklr.NewTool(tacklr.ToolConfig{Name: "mounts", Access: tacklr.ToolReadAccess, Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		var got []string
		for _, b := range cc.Bindings() {
			got = append(got, b.Alias()+":"+b.Provider)
		}
		return cc.SessionID() + " " + cc.RootID() + " " + strings.Join(got, ","), nil
	}})
	e := engineOf(t, agent(openaitest.ScriptedModel(t, openaitest.CallThenAnswer("mounts", `{}`)), mounts))
	id := create(t, e, engine.CreateSession{})
	auth := session.AuthContext{Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "docs"}}}}

	// Act
	evs := turn(t, e, id, func() error { return e.Prompt(t.Context(), id, engine.Prompt{Text: "read", Auth: auth}) })

	// Assert
	if got := results(evs); !slices.Equal(got, []string{string(id) + " " + string(id) + " docs:gdrive"}) {
		t.Fatalf("tool results %q (end %+v); want the session, its root and the prompt's Drive folder", got, last(evs))
	}
}

// TestEngine_aSpecialistReadsItsRootsCredentials: a specialist's side
// effect reads the credentials of the root of its session's tree.
func TestEngine_aSpecialistReadsItsRootsCredentials(t *testing.T) {
	t.Parallel()
	// Arrange
	whoami := tacklr.NewTool(tacklr.ToolConfig{Name: "whoami", Access: tacklr.ToolReadAccess, Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		return tacklr.SideEffect(cc, "whoami", tacklr.Retry{}, func(ctx context.Context, at tacklr.Attempt) (string, error) {
			c, err := at.Credential(ctx, "crm")
			return c.Token, err
		})
	}})
	model := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		switch last := openaitest.LastMessage(msgs); {
		case last.Role == message.RoleTool:
			return openaitest.Text("done")
		case last.Content == "look":
			return openaitest.Calls(openaitest.Call("w1", "whoami", `{}`))
		}
		return openaitest.Calls(openaitest.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"look","block":true}`))
	})
	a := agent(model)
	a.Specialists = []*tacklr.Specialist{{Name: "researcher", Model: model, Tools: []*tacklr.Tool{whoami}}}
	creds := testcreds.New(mount.Credential{Name: "crm", Token: "tok"})
	e := start(t, engine.Config{Agent: a, Ledger: memory.New(), Credentials: creds, Addr: "proc"})
	id := create(t, e, engine.CreateSession{})

	// Act
	end := last(prompt(t, e, id, "go"))

	// Assert
	if end.Type != session.EventComplete || !slices.Equal(creds.Calls(), []testcreds.Call{{Op: "get", Session: string(id), Name: "crm"}}) {
		t.Fatalf("end %+v, credential calls %+v; want the root's crm read", end, creds.Calls())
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
	a := agent(openaitest.ScriptedModel(t, openaitest.CallThenAnswer("deploy", `{}`)), deploy)
	cfg := engine.Config{Agent: a, Ledger: memory.New(), Addr: "proc"}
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
	forgot := make(chan string, 1)
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithAudit(func(_ context.Context, ev brain.AuditEvent) error {
		if ev.Op == brain.AuditErase {
			forgot <- ev.Namespace.String()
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
	a := agent(openaitest.ScriptedModel(t, func([]*message.Message) openaitest.Chunk { return openaitest.Text("hi") }))
	a.Brain, a.SearchNamespace = eng, ns
	cfg := engine.Config{Agent: a, Ledger: memory.New(), Addr: "proc"}
	e := start(t, cfg)
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	prompt(t, e, id, "hello")
	sub := subscribe(t, e, id)

	// Act
	closeErr := e.Close(ctx, id)
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventEnded })
	erased := <-forgot
	_, gone := e.Status(ctx, id)
	promptErr := e.Prompt(ctx, id, engine.Prompt{Text: "more"})
	again := e.Close(ctx, id)
	stopErr := e.Shutdown(ctx)
	cfg.Addr = "other"
	_, read := start(t, cfg).Status(ctx, id)

	// Assert
	if closeErr != nil || !errors.Is(gone, session.ErrNotFound) || erased != ns.ForSession(string(id)).String() {
		t.Fatalf("close %v, then %v, brain erased %v; want the session gone and its messages forgotten", closeErr, gone, erased)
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
	e := engineOf(t, agent(openaitest.ScriptedModel(t, nil)))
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
	model := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		switch last := openaitest.LastMessage(msgs); {
		case last.Content == "look":
			return openaitest.Text(token)
		case last.Role == message.RoleTool:
			return openaitest.Text("done")
		}
		return openaitest.Calls(openaitest.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"look","block":true}`))
	})
	a := agent(model)
	a.Brain, a.SearchNamespace = knowledge, ns
	a.Specialists = []*tacklr.Specialist{{Name: "researcher", Model: model}}
	e := engineOf(t, a)
	id := create(t, e, engine.CreateSession{})

	// Act
	end := last(prompt(t, e, id, "go"))
	page, _, err := knowledge.Search(t.Context(), brain.Scope{Namespace: ns}, brain.SearchRequest{Query: token, Kind: tacklr.KindEpisode})

	// Assert
	if end.Type != session.EventComplete || err != nil {
		t.Fatalf("end %+v, search %v; want the turn answered", end, err)
	}
	if hits := slices.Collect(page.Results.Objects()); len(hits) != 1 {
		t.Fatalf("episodes %+v; want the specialist's result kept once", hits)
	}
}

// expiring is an agent whose model calls read and count at once, then
// answers done once a call has a result. read logs its visit, a side
// effect, then syncs, a side effect that reads credential crm and fails
// with it expired unless its token is fresh; reads counts read's runs,
// visits its visits, and counts count's. creds holds crm stale, and
// refreshes it to nothing until the test renews it.
func expiring(t *testing.T) (a tacklr.AgentOptions, creds *testcreds.Store, reads, visits, counts *atomic.Int32) {
	t.Helper()
	reads, visits, counts = new(atomic.Int32), new(atomic.Int32), new(atomic.Int32)
	read := tacklr.NewTool(tacklr.ToolConfig{Name: "read", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		reads.Add(1)
		if _, err := tacklr.SideEffect(cc, "visit", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) { return visits.Add(1), nil }); err != nil {
			return "", err
		}
		return tacklr.SideEffect(cc, "sync", tacklr.Retry{}, func(ctx context.Context, at tacklr.Attempt) (string, error) {
			c, err := at.Credential(ctx, "crm")
			if err == nil && c.Token != "fresh" {
				err = fmt.Errorf("crm refused the token: %w", tacklr.ErrAuthExpired)
			}
			return "read", err
		})
	}})
	count := tacklr.NewTool(tacklr.ToolConfig{Name: "count", Handler: func(context.Context) (string, error) {
		counts.Add(1)
		return "counted", nil
	}})
	model := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		if len(openaitest.ToolResults(msgs)) > 0 {
			return openaitest.Text("done")
		}
		return openaitest.Calls(openaitest.Call("c1", "read", `{}`), openaitest.Call("c2", "count", `{}`))
	})
	return agent(model, read, count), testcreds.New(mount.Credential{Name: "crm", Provider: "crm.example", Token: "stale"}), reads, visits, counts
}

// waitsForCredentials prompts the session and returns once it waits for
// new credentials, with its expired event.
func waitsForCredentials(t *testing.T, e *engine.Engine, id session.ID) session.Event {
	t.Helper()
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	return until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventExpired })
}

// TestEngine_aSessionWaitsForCredentialsThatLapse: a call whose
// credentials the host cannot refresh does not fail the turn: the session
// logs that it waits for them, and its status names them. The host's
// renewal, or a prompt, runs the call again, which gets back the side
// effect it logged before the wait; the call that ran keeps its result.
func TestEngine_aSessionWaitsForCredentialsThatLapse(t *testing.T) {
	t.Parallel()
	for name, wake := range map[string]func(*engine.Engine, context.Context, session.ID) error{
		"the host's renewal": func(e *engine.Engine, ctx context.Context, id session.ID) error { return e.Renewed(ctx, id, "crm") },
		"a prompt": func(e *engine.Engine, ctx context.Context, id session.ID) error {
			return e.Prompt(ctx, id, engine.Prompt{Text: "again"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			a, creds, reads, visits, counts := expiring(t)
			e := start(t, engine.Config{Agent: a, Ledger: memory.New(), Credentials: creds, Addr: "proc"})
			ctx := t.Context()
			id := create(t, e, engine.CreateSession{})
			expired := waitsForCredentials(t, e, id)
			waiting, statusErr := e.Status(ctx, id)
			sub := subscribe(t, e, id)
			creds.Renews(mount.Credential{Name: "crm", Token: "fresh"})

			// Act
			wakeErr := wake(e, ctx, id)
			end := untilEnd(t, sub)

			// Assert
			want := &mount.Expired{Credentials: []string{"crm"}}
			if !reflect.DeepEqual(expired.Expired, want) || statusErr != nil || waiting.State != engine.Running || !reflect.DeepEqual(waiting.Expired, want) {
				t.Fatalf("expired %+v, status %+v %v; want crm named, and the session running", expired.Expired, waiting, statusErr)
			}
			if wakeErr != nil || last(end).Type != session.EventComplete || !slices.Contains(results(end), "read") || reads.Load() != 2 || visits.Load() != 1 || counts.Load() != 1 {
				t.Fatalf("wake %v, then %+v, read %d times, visited %d, count %d; want read run again and the turn complete, visit and count run once", wakeErr, last(end), reads.Load(), visits.Load(), counts.Load())
			}
		})
	}
}

// TestEngine_aCallThatLapsesNamingNoCredentialWaitsForAnyRenewal: a tool
// that ends with the user's credentials expired, naming none, makes its
// session wait for any renewal, which runs the call again.
func TestEngine_aCallThatLapsesNamingNoCredentialWaitsForAnyRenewal(t *testing.T) {
	t.Parallel()
	// Arrange
	var opens atomic.Int32
	open := tacklr.NewTool(tacklr.ToolConfig{Name: "open", Handler: func(context.Context) (string, error) {
		if opens.Add(1) == 1 {
			return "", mount.ErrAuthExpired
		}
		return "opened", nil
	}})
	model := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		if len(openaitest.ToolResults(msgs)) > 0 {
			return openaitest.Text("done")
		}
		return openaitest.Calls(openaitest.Call("c1", "open", `{}`))
	})
	e := start(t, engine.Config{Agent: agent(model, open), Ledger: memory.New(), Addr: "proc"})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	expired := waitsForCredentials(t, e, id)
	sub := subscribe(t, e, id)

	// Act
	renewErr := e.Renewed(ctx, id, "crm")
	end := untilEnd(t, sub)

	// Assert
	if !reflect.DeepEqual(expired.Expired, &mount.Expired{}) || renewErr != nil || last(end).Type != session.EventComplete || !slices.Contains(results(end), "opened") {
		t.Fatalf("expired %+v, renewed %v, then %+v; want the call run again and the turn complete", expired.Expired, renewErr, end)
	}
}

// TestEngine_aSessionComesBackWaitingForCredentials: a session that waits
// for credentials when its engine stops waits for them on the engine that
// recovers it, which runs no step until the host renews them.
func TestEngine_aSessionComesBackWaitingForCredentials(t *testing.T) {
	t.Parallel()
	// Arrange
	a, creds, reads, _, _ := expiring(t)
	cfg := engine.Config{Agent: a, Ledger: memory.New(), Credentials: creds, Addr: "proc"}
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
	readsWhileWaiting := reads.Load()
	sub := subscribe(t, second, id)
	creds.Renews(mount.Credential{Name: "crm", Token: "fresh"})
	renewErr := second.Renewed(ctx, id)
	end := last(untilEnd(t, sub))

	// Assert
	if recoverErr != nil || statusErr != nil || waiting.State != engine.Running || !reflect.DeepEqual(waiting.Expired, &mount.Expired{Credentials: []string{"crm"}}) || readsWhileWaiting != 1 {
		t.Fatalf("recover %v, status %+v %v, read %d times; want the session waiting with read run once", recoverErr, waiting, statusErr, readsWhileWaiting)
	}
	if renewErr != nil || end.Type != session.EventComplete {
		t.Fatalf("renewed %v, then %+v; want the turn complete", renewErr, end)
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
		ends    session.EventType
		settled func(engine.Status, error) bool
	}{
		"a cancel": {(*engine.Engine).Cancel, session.EventError, cancelled},
		"a close":  {(*engine.Engine).Close, session.EventEnded, closed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			a, creds, _, _, _ := expiring(t)
			e := start(t, engine.Config{Agent: a, Ledger: memory.New(), Credentials: creds, Addr: "proc"})
			ctx := t.Context()
			id := create(t, e, engine.CreateSession{})
			waitsForCredentials(t, e, id)
			sub := subscribe(t, e, id)

			// Act
			stopErr := tc.stop(e, ctx, id)
			until(t, sub, func(ev session.Event) bool { return ev.Type == tc.ends })
			settled := tc.settled(e.Status(ctx, id))

			// Assert
			if stopErr != nil || !settled {
				t.Fatalf("%s %v, settled %v; want the wait ended", name, stopErr, settled)
			}
		})
	}
}
