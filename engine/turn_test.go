package engine_test

import (
	"context"
	"errors"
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

// TestEngine_aCancelStopsTheStepThatRuns: a cancel stops the tool that
// runs, and the turn fails as cancelled.
func TestEngine_aCancelStopsTheStepThatRuns(t *testing.T) {
	t.Parallel()
	// Arrange
	started := make(chan struct{})
	block := tacklr.NewTool(tacklr.ToolConfig{Name: "block", Handler: func(ctx context.Context) (string, error) {
		close(started)
		<-ctx.Done()
		return "", ctx.Err()
	}})
	e := engineOf(t, agent(openaitest.ScriptedModel(t, openaitest.CallThenAnswer("block", `{}`)), block))
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})

	// Act
	end := last(turn(t, e, id, func() error {
		if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
			return err
		}
		<-started
		return e.Cancel(ctx, id)
	}))

	// Assert
	if failKind(end) != session.FailCancelled {
		t.Fatalf("the turn ended %+v; want it failed as cancelled", end)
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
	if unscoped.Type != session.EventError || !strings.Contains(unscoped.Content, "no tenant for unscoped") || unreadable.Type != session.EventError || unreadable.Content == "" {
		t.Fatalf("the unscoped turn ended %+v, the unreadable one %+v; want both failed naming why", unscoped, unreadable)
	}
}

// TestEngine_aSpecialistsToolSeesItsSessionAndItsRootsMountsAndCredentials:
// a tool a specialist calls sees its own session, the root of its tree
// and the folders the root's prompt mounts, and reads the root's
// credentials.
func TestEngine_aSpecialistsToolSeesItsSessionAndItsRootsMountsAndCredentials(t *testing.T) {
	t.Parallel()
	// Arrange
	seen := make(chan []string, 1)
	whoami := tacklr.NewTool(tacklr.ToolConfig{Name: "whoami", Access: tacklr.ToolReadAccess, Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		token, err := tacklr.SideEffect(cc, "whoami", tacklr.Retry{}, func(ctx context.Context, at tacklr.Attempt) (string, error) {
			c, err := at.Credential(ctx, "crm")
			return c.Token, err
		})
		got := []string{cc.SessionID(), cc.RootID(), token}
		for _, b := range cc.Bindings() {
			got = append(got, b.Alias()+":"+b.Provider)
		}
		seen <- got
		return token, err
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
	L := memory.New()
	e := start(t, engine.Config{Agent: a, Ledger: L, Credentials: creds, Addr: "proc"})
	id := create(t, e, engine.CreateSession{})
	auth := engine.AuthContext{Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "docs"}}}}

	// Act
	end := last(turn(t, e, id, func() error { return e.Prompt(t.Context(), id, engine.Prompt{Text: "go", Auth: auth}) }))
	children, err := L.Children(t.Context(), id)

	// Assert
	if end.Type != session.EventComplete || err != nil || len(children) != 1 {
		t.Fatalf("end %+v, children %v %v; want the turn answered by its specialist", end, children, err)
	}
	if got, want := <-seen, []string{string(children[0]), string(id), "tok", "docs:gdrive"}; !slices.Equal(got, want) || !slices.Equal(creds.Calls(), []testcreds.Call{{Op: "get", Session: string(id), Name: "crm"}}) {
		t.Fatalf("the tool saw %q, the credential calls %+v; want %q and the root's crm read", got, creds.Calls(), want)
	}
}

// TestEngine_aPromptsAutoApproveLastsUntilAPromptTurnsItOff: a prompt that
// turns auto-approve on runs a call its middleware would ask for, and the
// session keeps it on, as its status says, until a prompt turns it off.
func TestEngine_aPromptsAutoApproveLastsUntilAPromptTurnsItOff(t *testing.T) {
	t.Parallel()
	// Arrange
	deploy := tacklr.NewTool(tacklr.ToolConfig{Name: "deploy", Middleware: []tacklr.Middleware{tacklr.UnlessAutoApprove(tacklr.AskPermission)}, Handler: func(context.Context) (string, error) { return "deployed", nil }})
	e := engineOf(t, agent(openaitest.ScriptedModel(t, openaitest.CallThenAnswer("deploy", `{}`)), deploy))
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	auto := func(on *bool) []session.Event {
		return turn(t, e, id, func() error { return e.Prompt(ctx, id, engine.Prompt{Text: "ship", AutoApprove: on}) })
	}

	// Act
	approved := auto(new(true))
	kept, statusErr := e.Status(ctx, id)
	again := auto(nil)
	off := auto(new(false))

	// Assert
	if statusErr != nil || !kept.AutoApprove || last(approved).Type != session.EventComplete || last(again).Type != session.EventComplete {
		t.Fatalf("status %+v %v, turns ended %v then %v; want both deploys run without asking", kept, statusErr, last(approved), last(again))
	}
	if ask := last(off).Ask; ask == nil || ask.Permission.Tool != "deploy" {
		t.Fatalf("with auto-approve off the turn ended %+v, want it asking to deploy", last(off))
	}
}

// TestEngine_refusesABadRequest: a specialist the agent does not have,
// MCP servers an agent with no MCP client cannot reach, state with an
// empty key or that JSON cannot hold, and an answer to no ask are
// invalid.
func TestEngine_refusesABadRequest(t *testing.T) {
	t.Parallel()
	// Arrange
	e := engineOf(t, agent(openaitest.ScriptedModel(t, nil)))
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	servers := []session.MCPServer{{Name: "remote", Type: session.MCPHTTP, URL: "http://127.0.0.1:1/mcp"}}

	// Act
	_, nobody := e.CreateSession(ctx, engine.CreateSession{Specialist: "nobody"})
	invalid := map[string]error{
		"a create's unknown specialist": nobody,
		"a prompt's MCP servers":        e.Prompt(ctx, id, engine.Prompt{Text: "x", MCPServers: servers}),
		"a prompt's state with no key":  e.Prompt(ctx, id, engine.Prompt{Text: "x", State: map[string]any{"": 1}}),
		"a resume's bad state":          e.Resume(ctx, id, engine.Resume{State: map[string]any{"f": func() {}}}),
		"an answer to no ask":           e.Resume(ctx, id, engine.Resume{CallID: "nope", Answer: session.Answer{Text: "x"}}),
	}

	// Assert
	for name, err := range invalid {
		if !errors.Is(err, tacklr.ErrInvalid) {
			t.Errorf("%s: %v; want invalid", name, err)
		}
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
	e := engineOf(t, agent(openaitest.ScriptedModel(t, openaitest.CallThenAnswer("open", `{}`)), open))
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	expired := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventExpired })

	// Act
	renewErr := e.Renewed(ctx, id, "crm")
	end := untilEnd(t, sub)

	// Assert
	if !reflect.DeepEqual(expired.Expired, &mount.Expired{}) || renewErr != nil || last(end).Type != session.EventComplete || !slices.Contains(results(end), "opened") {
		t.Fatalf("expired %+v, renewed %v, then %+v; want the call run again and the turn complete", expired.Expired, renewErr, end)
	}
}
