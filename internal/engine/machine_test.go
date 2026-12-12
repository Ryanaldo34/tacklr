package engine_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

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

// TestEngine_aPromptsAutoApproveLastsUntilAPromptTurnsItOff: a prompt that
// turns auto-approve on runs a call its middleware would ask for, and the
// session keeps it on, as its status says, until a prompt turns it off;
// then the turn parks on the ask, and a resume that allows the call goes
// on with it.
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
	var resumed []session.Event
	if ask := last(off).Ask; ask != nil {
		resumed = turn(t, e, id, func() error {
			return e.Resume(ctx, id, session.Resume{CallID: ask.CallID, Answer: session.Answer{Option: session.AllowOnce}})
		})
	}

	// Assert
	if statusErr != nil || !kept.AutoApprove || last(approved).Type != session.EventComplete || last(again).Type != session.EventComplete {
		t.Fatalf("status %+v %v, turns ended %v then %v; want both deploys run without asking", kept, statusErr, last(approved), last(again))
	}
	if ask := last(off).Ask; ask == nil || ask.Permission.Tool != "deploy" {
		t.Fatalf("with auto-approve off the turn ended %+v, want it asking to deploy", last(off))
	}
	if last(resumed).Type != session.EventComplete || !slices.Equal(results(resumed), []string{"deployed"}) {
		t.Fatalf("the resumed turn ended %+v with results %q; want the deploy run", last(resumed), results(resumed))
	}
}

// TestEngine_aCallThatLapsesNamingNoCredentialFailsTheTurn: an expiry
// that names no credential has nothing to wait for: the turn fails with
// it.
func TestEngine_aCallThatLapsesNamingNoCredentialFailsTheTurn(t *testing.T) {
	t.Parallel()
	// Arrange
	open := func(c registrytest.Call) {
		_, _ = c.End(agenthost.End{Error: agenthost.ErrorOf(fault.ErrAuthExpired)})
	}
	e := engineOf(t, openaitest.ScriptedURL(t, openaitest.CallThenAnswer("open", `{}`)), map[string]func(registrytest.Call){"open": open})
	id := create(t, e, session.Create{})

	// Act
	end := last(prompt(t, e, id, "go"))

	// Assert
	if end.Type != session.EventError || end.Content != fault.ErrAuthExpired.Error() {
		t.Fatalf("the turn ended %+v; want it failed with the unnamed expiry", end)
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
