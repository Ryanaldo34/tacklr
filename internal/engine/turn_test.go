package engine_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// engineOf is an engine whose agent host's agent runs on the provider at
// the URL provider with tools, by name.
func engineOf(t *testing.T, provider string, tools map[string]func(registrytest.Call)) *engine.Engine {
	t.Helper()
	e, _ := hosted(t, provider, registrytest.Manifest(slices.Sorted(maps.Keys(tools))...), registrytest.Tools{Tools: tools})
	return e
}

func create(t *testing.T, e *engine.Engine, req session.Create) session.ID {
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
	return turn(t, e, id, func() error { return e.Prompt(t.Context(), id, session.Prompt{Text: text}) })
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

// TestEngine_anInterruptStopsAHangingToolAndAHangingModelRequest: an
// interrupt stops the tool that hangs, whose call ends interrupted, and
// parks the turn as interrupted; the next prompt resumes it, and a
// cancel stops the model request that then hangs and ends the turn as
// cancelled.
func TestEngine_anInterruptStopsAHangingToolAndAHangingModelRequest(t *testing.T) {
	t.Parallel()
	// Arrange
	blocking, thinking := make(chan struct{}), make(chan struct{})
	block := func(c registrytest.Call) {
		close(blocking)
		untilReset(c)
	}
	model := openaitest.URL(t, func(ctx context.Context, msgs []*message.Message, _ []string, ch chan<- openaitest.Chunk) {
		if openaitest.LastMessage(msgs).Content == "go" {
			ch <- openaitest.Calls(openaitest.Call("b1", "block", `{}`))
			return
		}
		close(thinking)
		<-ctx.Done()
	})
	e := engineOf(t, model, map[string]func(registrytest.Call){"block": block})
	ctx := t.Context()
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-blocking

	// Act
	parkErr := e.Interrupt(ctx, id, session.Interrupt{})
	var parkedEvents []session.Event
	until(t, sub, func(ev session.Event) bool {
		parkedEvents = append(parkedEvents, ev)
		return ev.Type == session.EventInterrupted
	})
	parked, statusErr := e.Status(ctx, id)
	resumeErr := e.Prompt(ctx, id, session.Prompt{Text: "think"})
	<-thinking
	cancelErr := e.Interrupt(ctx, id, session.Interrupt{Cancel: true})
	end := last(untilEnd(t, sub))

	// Assert
	if parkErr != nil || statusErr != nil || !parked.Interrupted || !slices.Equal(results(parkedEvents), []string{"block: interrupted by the user"}) {
		t.Fatalf("interrupt %v, status %+v %v, results %q; want the call interrupted and the turn parked as interrupted", parkErr, parked, statusErr, results(parkedEvents))
	}
	if resumeErr != nil || cancelErr != nil || failKind(end) != session.FailCancelled {
		t.Fatalf("resume %v, cancel %v, end %+v; want the resumed turn cancelled", resumeErr, cancelErr, end)
	}
}

// TestEngine_aQueuedPromptWaitsForTheToolsAndAnInterruptingOneStopsThem:
// a prompt sent while a tool runs steers the turn once the tool ended; one
// sent with Interrupt ends the tool's call interrupted and steers the
// turn at once.
func TestEngine_aQueuedPromptWaitsForTheToolsAndAnInterruptingOneStopsThem(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		interrupt bool
		want      string
	}{
		"queued":       {false, "done: slow-ok"},
		"interrupting": {true, "done: slow: interrupted by the user"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			started, release := make(chan struct{}), make(chan struct{})
			slow := func(call registrytest.Call) {
				close(started)
				if c.interrupt {
					untilReset(call)
					return
				}
				<-release
				_, _ = call.End(agenthost.End{Output: "slow-ok"})
			}
			model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
				if openaitest.LastMessage(msgs).Content == "go" {
					return openaitest.Calls(openaitest.Call("c1", "slow", `{}`))
				}
				return openaitest.Text("done: " + strings.Join(openaitest.ToolResults(msgs), ", "))
			})
			e := engineOf(t, model, map[string]func(registrytest.Call){"slow": slow})
			ctx := t.Context()
			id := create(t, e, session.Create{})
			sub := subscribe(t, e, id)
			if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
				t.Fatal(err)
			}
			<-started

			// Act
			steerErr := e.Prompt(ctx, id, session.Prompt{Text: "now", Interrupt: c.interrupt})
			close(release)
			end := untilEnd(t, sub)

			// Assert
			if steerErr != nil || last(end).Type != session.EventComplete || !slices.ContainsFunc(end, func(ev session.Event) bool { return ev.Type == session.EventMessage && ev.Content == c.want }) {
				t.Fatalf("steer %v, then %+v; want the turn answered %q", steerErr, end, c.want)
			}
		})
	}
}

// TestEngine_aPromptTheModelCannotReadFailsItsTurn: a prompt of content
// the session's model cannot read fails the turn, naming why.
func TestEngine_aPromptTheModelCannotReadFailsItsTurn(t *testing.T) {
	t.Parallel()
	// Arrange
	e := engineOf(t, openaitest.ScriptedURL(t, nil), nil)
	image := &message.Message{Role: message.RoleUser, ContentParts: []message.ContentPart{{
		Type: message.ContentTypeInputImage, FileData: &message.FileData{MIMEType: "image/png"},
	}}}
	id := create(t, e, session.Create{})

	// Act
	end := last(turn(t, e, id, func() error { return e.Prompt(t.Context(), id, session.Prompt{UserMessage: image}) }))

	// Assert
	if end.Type != session.EventError || !strings.Contains(end.Content, "an image needs a URL") {
		t.Fatalf("the turn ended %+v; want it failed naming why", end)
	}
}

// TestEngine_aSpecialistsToolSeesItsSessionAndItsRootsMounts: a tool a
// specialist calls runs in its own session, under the root of its tree,
// with the folders the root's prompt mounts.
func TestEngine_aSpecialistsToolSeesItsSessionAndItsRootsMounts(t *testing.T) {
	t.Parallel()
	// Arrange
	seen := make(chan agenthost.Session, 1)
	tools := map[string]func(registrytest.Call){
		"spawn_specialist": func(c registrytest.Call) {
			_, err := c.Ask("", agenthost.TypeChildrenSpawn, agenthost.Spawn{Specialist: "researcher", Task: "look", Block: true}, new(agenthost.Child))
			_, _ = c.End(agenthost.End{Error: errorOf(err)})
		},
		"whoami": func(c registrytest.Call) {
			seen <- c.Session
			_, _ = c.End(agenthost.End{Output: "me"})
		},
	}
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch last := openaitest.LastMessage(msgs); {
		case last.Role == message.RoleTool:
			return openaitest.Text("done")
		case last.Content == "look":
			return openaitest.Calls(openaitest.Call("w1", "whoami", `{}`))
		}
		return openaitest.Calls(openaitest.Call("sp1", "spawn_specialist", `{}`))
	})
	L := memory.New()
	e, _ := hostedWith(t, engine.Config{Ledger: L}, model, researching([]string{"spawn_specialist"}, []string{"whoami"}), registrytest.Tools{Tools: tools})
	id := create(t, e, session.Create{})
	auth := session.AuthContext{Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "docs"}}}}

	// Act
	end := last(turn(t, e, id, func() error { return e.Prompt(t.Context(), id, session.Prompt{Text: "go", Auth: auth}) }))
	children, err := L.Children(t.Context(), id)

	// Assert
	if end.Type != session.EventComplete || err != nil || len(children) != 1 {
		t.Fatalf("end %+v, children %v %v; want the turn answered by its specialist", end, children, err)
	}
	got := <-seen
	if got.ID != string(children[0]) || got.Root != string(id) || len(got.Mounts) != 1 || got.Mounts[0].Alias()+":"+got.Mounts[0].Provider != "docs:gdrive" {
		t.Fatalf("the tool ran in %+v; want the specialist's session under %s with docs:gdrive", got, id)
	}
}

// errorOf is err as an end carries it; nil for none.
func errorOf(err error) *agenthost.Error {
	if err == nil {
		return nil
	}
	return agenthost.ErrorOf(err)
}

// TestEngine_aPromptsAutoApproveLastsUntilAPromptTurnsItOff: a prompt that
// turns auto-approve on runs a call its middleware would ask for, and the
// session keeps it on, as its status says, until a prompt turns it off.
func TestEngine_aPromptsAutoApproveLastsUntilAPromptTurnsItOff(t *testing.T) {
	t.Parallel()
	// Arrange
	m := registrytest.Manifest("deploy")
	m.Tools[0].Middleware.Before = true
	host := registrytest.Tools{
		Tools: map[string]func(registrytest.Call){"deploy": func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "deployed"}) }},
		Middleware: func(_ string, inv agenthost.Invocation) (any, *agenthost.Error) {
			kind := agenthost.InstructAsk
			if inv.AutoApprove {
				kind = agenthost.InstructRun
			}
			return agenthost.Instructions{Instructions: []agenthost.Instruction{{Kind: kind}}}, nil
		},
	}
	e, _ := hosted(t, openaitest.ScriptedURL(t, openaitest.CallThenAnswer("deploy", `{}`)), m, host)
	ctx := t.Context()
	id := create(t, e, session.Create{})
	auto := func(on *bool) []session.Event {
		return turn(t, e, id, func() error { return e.Prompt(ctx, id, session.Prompt{Text: "ship", AutoApprove: on}) })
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

// TestEngine_refusesABadRequest: MCP servers that share a name, one that
// is not valid, state with an empty key or that JSON cannot hold, an answer to no ask,
// and a renewal that names no credential are invalid; a session of an
// agent or a specialist its agent host does not have is not found.
func TestEngine_refusesABadRequest(t *testing.T) {
	t.Parallel()
	// Arrange
	e := engineOf(t, openaitest.ScriptedURL(t, nil), nil)
	ctx := t.Context()
	id := create(t, e, session.Create{})
	server := session.MCPServer{Name: "remote", Type: session.MCPHTTP, URL: "http://127.0.0.1:1/mcp"}

	// Act
	_, nobody := e.CreateSession(ctx, session.Create{Specialist: "nobody"})
	_, billing := e.CreateSession(ctx, session.Create{Agent: "billing"})
	invalid := map[string]error{
		"a prompt's MCP servers":        e.Prompt(ctx, id, session.Prompt{Text: "x", MCPServers: []session.MCPServer{server, server}}),
		"a prompt's server with no URL": e.Prompt(ctx, id, session.Prompt{Text: "x", MCPServers: []session.MCPServer{{Name: "bare", Type: session.MCPHTTP}}}),
		"a prompt's state with no key":  e.Prompt(ctx, id, session.Prompt{Text: "x", State: map[string]any{"": 1}}),
		"a resume's bad state":          e.Resume(ctx, id, session.Resume{State: map[string]any{"f": func() {}}}),
		"an answer to no ask":           e.Resume(ctx, id, session.Resume{CallID: "nope", Answer: session.Answer{Text: "x"}}),
		"a renewal naming nothing":      e.Renewed(ctx, id),
	}

	// Assert
	for name, err := range invalid {
		if !errors.Is(err, fault.ErrInvalid) {
			t.Errorf("%s: %v; want invalid", name, err)
		}
	}
	if !errors.Is(nobody, fault.ErrNotFound) || !errors.Is(billing, fault.ErrNotFound) || !strings.Contains(billing.Error(), "agent billing is not in agent host acme") {
		t.Fatalf("a create of an unknown specialist %v, of an unknown agent %v; want both not found", nobody, billing)
	}
}

// TestEngine_aCallThatLapsesNamingNoCredentialFailsTheTurn: an expiry
// that names no credential has nothing to wait for: the turn fails with
// it.
func TestEngine_aCallThatLapsesNamingNoCredentialFailsTheTurn(t *testing.T) {
	t.Parallel()
	// Arrange
	open := func(c registrytest.Call) {
		_, _ = c.End(agenthost.End{Error: agenthost.ErrorOf(credential.ErrExpired)})
	}
	e := engineOf(t, openaitest.ScriptedURL(t, openaitest.CallThenAnswer("open", `{}`)), map[string]func(registrytest.Call){"open": open})
	id := create(t, e, session.Create{})

	// Act
	end := last(prompt(t, e, id, "go"))

	// Assert
	if end.Type != session.EventError || end.Content != credential.ErrExpired.Error() {
		t.Fatalf("the turn ended %+v; want it failed with the unnamed expiry", end)
	}
}
