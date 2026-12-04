package engine_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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

const (
	askArgs = `{"question":"Pick?","choices":[{"title":"A"},{"title":"B"}]}`
	allow   = `{"optionId":"allow-once"}`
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

// answer is a turn of the answer to the call the turn parked on.
func answer(t *testing.T, e *engine.Engine, id session.ID, parked session.Event, value string) []session.Event {
	t.Helper()
	return turn(t, e, id, func() error {
		return e.Resume(t.Context(), id, session.Resume{Responses: map[string][]byte{parked.MessageID: []byte(value)}})
	})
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

// durable are the events of evs that are not deltas.
func durable(evs []session.Event) []session.Event {
	return slices.DeleteFunc(slices.Clone(evs), func(ev session.Event) bool { return ev.Delta })
}

func types(evs []session.Event) []session.EventType {
	out := make([]session.EventType, len(evs))
	for i, ev := range evs {
		out[i] = ev.Type
	}
	return out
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

// deltas is the text evs streamed as deltas.
func deltas(evs []session.Event) string {
	var b strings.Builder
	for _, ev := range evs {
		if ev.Delta {
			b.WriteString(ev.Content)
		}
	}
	return b.String()
}

// requests records the conversation of each model request: each user
// message's text and each tool result as "result <call id>".
type requests struct {
	mu   sync.Mutex
	seen [][]string
}

func (r *requests) add(msgs []*message.Message) int {
	var seq []string
	for _, m := range msgs {
		switch m.Role {
		case message.RoleTool:
			seq = append(seq, "result "+m.ToolCallID)
		case message.RoleUser:
			seq = append(seq, m.Content)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, seq)
	return len(r.seen)
}

func (r *requests) all() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.seen)
}

// gate is a tool that asks for permission, then answers name-ok.
func gate(name string, runs *atomic.Int32) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{Name: name, OnCall: []tacklr.OnCallFunc{tacklr.ToolPermissionOnCall}, Handler: func(context.Context) (string, error) {
		runs.Add(1)
		return name + "-ok", nil
	}})
}

// schedule is a tool that starts the job name on task, and with wait
// waits on it.
func schedule(tool, name string, wait bool) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{Name: tool, Handler: func(ctx context.Context, cc *tacklr.CallContext) (string, error) {
		job, err := cc.Schedule(ctx, tacklr.JobRequest{Name: name, Task: "q3", Wait: wait})
		return job.ID, err
	}})
}

// TestEngine_aPromptRunsATurnAndKeepsItsConversation: a prompt runs a turn
// with its tool, streams its deltas live, and keeps its whole events in the
// log; the next turn sees the first.
func TestEngine_aPromptRunsATurnAndKeepsItsConversation(t *testing.T) {
	t.Parallel()
	// Arrange
	lookup := tacklr.NewTool(tacklr.ToolConfig{Name: "lookup", Handler: func(context.Context) (string, error) { return "42", nil }})
	var sawFirst atomic.Bool
	reply := testkit.CallThenAnswer("lookup", `{}`)
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		if slices.ContainsFunc(msgs, func(m *message.Message) bool { return m.Role == message.RoleAssistant && m.Content == "done: 42" }) {
			sawFirst.Store(true)
		}
		return reply(msgs)
	})
	e := engineOf(t, agent(model, lookup), nil)
	ctx := t.Context()
	id := create(t, e, session.CreateSession{})

	// Act
	first := prompt(t, e, id, "what is it?")
	st, stErr := e.Status(ctx, id)
	logged, err := e.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	fromLog := untilEnd(t, logged)
	second := prompt(t, e, id, "again")

	// Assert
	want := []session.EventType{session.EventFunctionCall, session.EventToolResult, session.EventMessage, session.EventComplete}
	if !slices.Equal(types(durable(first)), want) || !slices.Equal(results(first), []string{"42"}) || deltas(first) != "done: 42" {
		t.Fatalf("events %+v; want the call, its result, the answer streamed and whole, and the end", first)
	}
	if stErr != nil || st.State != session.Complete || st.Result != "done: 42" || st.Waiting || st.ID != id {
		t.Fatalf("status %+v %v; want the turn complete with its answer", st, stErr)
	}
	if !slices.Equal(types(fromLog), want) || deltas(fromLog) != "" {
		t.Fatalf("the log %+v; want the turn's whole events and no delta", fromLog)
	}
	if !sawFirst.Load() || !slices.Equal(types(durable(second)), want) {
		t.Fatalf("the next turn saw the first %v, events %v; want the conversation kept and its own events", sawFirst.Load(), types(durable(second)))
	}
}

// TestEngine_aParkedTurnWaitsAndGoesOnWithItsAnswer: a turn parked on a
// question waits, and a prompt sent meanwhile keeps the park. The answer is
// the call's result, and the steer follows it in the model's next request.
func TestEngine_aParkedTurnWaitsAndGoesOnWithItsAnswer(t *testing.T) {
	t.Parallel()
	// Arrange
	confirm := tacklr.NewTool(tacklr.ToolConfig{Name: "confirm", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		answer, err := cc.Park(&tacklr.UserSelectionInterrupt{Question: "Delete?", Options: []tacklr.UserChoice{{Title: "Delete"}, {Title: "Keep"}}})
		if err != nil {
			return "", err
		}
		chosen, _ := answer.(*tacklr.UserSelectionInterrupt)
		return "chose " + chosen.ConfirmedChoice.Title, nil
	}})
	var reqs requests
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		if reqs.add(msgs) == 1 {
			return testkit.Calls(testkit.Call("c1", "confirm", `{}`))
		}
		return testkit.Text("done")
	})
	e := engineOf(t, agent(model, confirm), nil)
	ctx := t.Context()
	id := create(t, e, session.CreateSession{})
	parked := last(prompt(t, e, id, "clean up"))
	waiting, waitErr := e.Status(ctx, id)

	// Act
	steerErr := e.Prompt(ctx, id, session.Prompt{Text: "steer"})
	evs := answer(t, e, id, parked, `{"selectionIdx":0}`)

	// Assert
	if parked.Type != session.EventInterrupt || waitErr != nil || !waiting.Waiting || waiting.State != session.Running {
		t.Fatalf("parked %+v, status %+v %v; want the turn waiting on the question", parked, waiting, waitErr)
	}
	want := [][]string{{"clean up"}, {"clean up", "result c1", "steer"}}
	if steerErr != nil || last(evs).Type != session.EventComplete || !slices.Equal(results(evs), []string{"chose Delete"}) || !slices.EqualFunc(reqs.all(), want, slices.Equal) {
		t.Fatalf("steer %v, after the answer %+v, requests %q; want the answer as the call's result, then the steer", steerErr, evs, reqs.all())
	}
}

// TestEngine_twoCallsThatAskForPermissionParkOneAtATime: two calls of one
// reply that ask for permission park one at a time. Each runs once on its
// answer, and every result comes back in call order.
func TestEngine_twoCallsThatAskForPermissionParkOneAtATime(t *testing.T) {
	t.Parallel()
	// Arrange
	var runs atomic.Int32
	free := tacklr.NewTool(tacklr.ToolConfig{Name: "free", Handler: func(context.Context) (string, error) { return "free-ok", nil }})
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		if len(testkit.ToolResults(msgs)) == 3 {
			return testkit.Text("done: " + strings.Join(testkit.ToolResults(msgs), ", "))
		}
		return testkit.Calls(testkit.Call("g1", "gate1", `{}`), testkit.Call("free", "free", `{}`), testkit.Call("g2", "gate2", `{}`))
	})
	e := engineOf(t, agent(model, gate("gate1", &runs), free, gate("gate2", &runs)), nil)
	id := create(t, e, session.CreateSession{})

	// Act
	first := last(prompt(t, e, id, "go"))
	second := last(answer(t, e, id, first, allow))
	end := last(answer(t, e, id, second, allow))
	st, err := e.Status(t.Context(), id)

	// Assert
	if first.MessageID != "g1" || second.MessageID != "g2" || end.Type != session.EventComplete || runs.Load() != 2 {
		t.Fatalf("parks %q then %q, end %+v, gated runs %d; want gate1 then gate2 parked, each run once", first.MessageID, second.MessageID, end, runs.Load())
	}
	if err != nil || st.Result != "done: gate1-ok, free-ok, gate2-ok" {
		t.Fatalf("status %+v %v; want every result in call order", st, err)
	}
}

// TestEngine_aParkedCallRunsAgainOnItsResumeWithThePromptsState: a tool
// whose credentials expired parks the turn, and runs again on the resume.
// The prompt's state reaches it across the park, and its own change to
// that state is what the next call reads.
func TestEngine_aParkedCallRunsAgainOnItsResumeWithThePromptsState(t *testing.T) {
	t.Parallel()
	// Arrange
	var calls atomic.Int32
	cloud := tacklr.NewTool(tacklr.ToolConfig{Name: "cloud", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		if calls.Add(1) == 1 {
			return "", fmt.Errorf("gdrive: %w", tacklr.ErrAuthExpired)
		}
		v, _ := cc.StateGet("k")
		return fmt.Sprintf("cloud saw %v", v), cc.StateSet("k", "tool")
	}})
	read := tacklr.NewTool(tacklr.ToolConfig{Name: "read", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		v, _ := cc.StateGet("k")
		return fmt.Sprintf("read saw %v", v), nil
	}})
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		switch len(testkit.ToolResults(msgs)) {
		case 0:
			return testkit.Calls(testkit.Call("c1", "cloud", `{}`))
		case 1:
			return testkit.Calls(testkit.Call("r1", "read", `{}`))
		}
		return testkit.Text("done")
	})
	e := engineOf(t, agent(model, cloud, read), nil)
	ctx := t.Context()
	id := create(t, e, session.CreateSession{})

	// Act
	parked := last(turn(t, e, id, func() error {
		return e.Prompt(ctx, id, session.Prompt{Text: "go", State: map[string]any{"k": "host"}})
	}))
	evs := answer(t, e, id, parked, `{}`)

	// Assert
	if parked.Type != session.EventInterrupt || last(evs).Type != session.EventComplete || !slices.Equal(results(evs), []string{"cloud saw host", "read saw tool"}) {
		t.Fatalf("parked %+v, then %+v; want the park, then the host value across it and the tool's own change kept", parked, evs)
	}
}

// TestEngine_aResumeSentWhileTheTurnRunsWaitsForItsPark: a resume that
// comes while the turn runs, before it parks, answers the park once it
// parks.
func TestEngine_aResumeSentWhileTheTurnRunsWaitsForItsPark(t *testing.T) {
	t.Parallel()
	// Arrange
	var e *engine.Engine
	var id session.ID
	early := tacklr.NewTool(tacklr.ToolConfig{Name: "early", Handler: func(ctx context.Context) (string, error) {
		return "sent", e.Resume(ctx, id, session.Resume{Responses: map[string][]byte{"ask1": []byte(`{"selectionIdx":1}`)}})
	}})
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		switch len(testkit.ToolResults(msgs)) {
		case 0:
			return testkit.Calls(testkit.Call("early", "early", `{}`))
		case 1:
			return testkit.Calls(testkit.Call("ask1", "ask_user_choice", askArgs))
		}
		return testkit.Text("chose")
	})
	e = engineOf(t, agent(model, early), nil)
	id = create(t, e, session.CreateSession{})
	sub := subscribe(t, e, id)

	// Act
	if err := e.Prompt(t.Context(), id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	parked := untilEnd(t, sub)
	end := untilEnd(t, sub)

	// Assert
	if last(parked).Type != session.EventInterrupt || last(end).Type != session.EventComplete {
		t.Fatalf("events %+v then %+v; want the turn parked, then answered by the early resume", parked, end)
	}
}

// TestEngine_anAnswerToNoParkedCallFailsTheTurn: a resume with an answer to
// no parked call fails the turn: one beside the parked call's answer, one
// in its place, and one to a session that is not parked, with an id or
// without.
func TestEngine_anAnswerToNoParkedCallFailsTheTurn(t *testing.T) {
	t.Parallel()
	nope := []byte(allow)
	for name, tc := range map[string]struct {
		park    bool
		answers map[string][]byte
	}{
		"in place of the parked call's":   {true, map[string][]byte{"nope": nope}},
		"beside the parked call's":        {true, map[string][]byte{"c1": nope, "nope": nope}},
		"to a session that is not parked": {false, map[string][]byte{"nope": nope}},
		"without an id":                   {false, map[string][]byte{"": nope}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			var runs atomic.Int32
			model := testkit.ScriptedModel(t, func([]*message.Message) tacklr.LLMResponseChunk {
				return testkit.Calls(testkit.Call("c1", "gate", `{}`))
			})
			e := engineOf(t, agent(model, gate("gate", &runs)), nil)
			id := create(t, e, session.CreateSession{})
			if tc.park {
				prompt(t, e, id, "go")
			}

			// Act
			end := last(turn(t, e, id, func() error { return e.Resume(t.Context(), id, session.Resume{Responses: tc.answers}) }))

			// Assert
			if end.Type != session.EventError || !strings.Contains(end.Fail, "no tool call id found for interrupt") || runs.Load() != 0 {
				t.Fatalf("end %+v, gate runs %d; want the turn failed on the unknown answer", end, runs.Load())
			}
		})
	}
}

// TestEngine_aCancelFailsTheTurnWhereverItIs: a cancel fails the turn as
// cancelled while its model answers, while a tool runs, while a call waits
// on its job, while the finished turn waits on its background job, and
// while it is parked; it stops those jobs. The session runs the next
// prompt, and a cancel while it is idle makes no event.
func TestEngine_aCancelFailsTheTurnWhereverItIs(t *testing.T) {
	t.Parallel()
	// Arrange
	started := make(chan struct{}, 1)
	var stopped atomic.Int32
	block := tacklr.NewTool(tacklr.ToolConfig{Name: "block", Handler: func(ctx context.Context) (string, error) {
		started <- struct{}{}
		<-ctx.Done()
		return "", ctx.Err()
	}})
	model := testkit.HTTPModel(t, func(ctx context.Context, msgs []*message.Message, _ []string, ch chan<- tacklr.LLMResponseChunk) {
		switch last := testkit.LastMessage(msgs); {
		case last.Content == "q3":
			ch <- testkit.Text("never")
		case last.Role == message.RoleTool:
			ch <- testkit.Text("waiting")
		case last.Content == "think":
			started <- struct{}{}
			<-ctx.Done()
		case last.Content == "hello":
			ch <- testkit.Text("hi")
		case last.Content == "ask":
			ch <- testkit.Calls(testkit.Call("ask1", "ask_user_choice", askArgs))
		default:
			ch <- testkit.Calls(testkit.Call(last.Content, last.Content, `{}`))
		}
	})
	ci := func(ctx context.Context, _ string) (string, error) {
		started <- struct{}{}
		<-ctx.Done()
		stopped.Add(1)
		return "", ctx.Err()
	}
	e := engineOf(t, agent(model, block, schedule("wait", "ci", true), schedule("background", "ci", false)), map[string]session.JobHandler{"ci": ci})
	ctx := t.Context()
	id := create(t, e, session.CreateSession{})
	cancelled := func(text string) session.Event {
		return last(turn(t, e, id, func() error {
			if err := e.Prompt(ctx, id, session.Prompt{Text: text}); err != nil {
				return err
			}
			if text != "ask" {
				<-started
			}
			return e.Cancel(ctx, id)
		}))
	}

	// Act
	ends := map[string]session.Event{}
	for _, text := range []string{"think", "block", "wait", "background"} {
		ends[text] = cancelled(text)
	}
	parked := last(prompt(t, e, id, "ask"))
	ends["ask"] = last(turn(t, e, id, func() error { return e.Cancel(ctx, id) }))
	idle := turn(t, e, id, func() error {
		if err := e.Cancel(ctx, id); err != nil {
			return err
		}
		return e.Prompt(ctx, id, session.Prompt{Text: "hello"})
	})
	jobs, jobsErr := e.Jobs(ctx, id)
	jobsStopped := eventually(func() bool { return stopped.Load() == 2 })

	// Assert
	for text, ev := range ends {
		if ev.Type != session.EventError || ev.FailKind != session.FailCancelled {
			t.Errorf("the turn of %q ended %+v; want it failed as cancelled", text, ev)
		}
	}
	if parked.Type != session.EventInterrupt || !slices.Equal(types(durable(idle)), []session.EventType{session.EventMessage, session.EventComplete}) {
		t.Fatalf("parked %+v, after an idle cancel %v; want the park, then only the next turn's answer", parked, types(durable(idle)))
	}
	if jobsErr != nil || len(jobs) != 0 || !jobsStopped {
		t.Fatalf("jobs %+v %v, both stopped %v; want none left and both stopped", jobs, jobsErr, jobsStopped)
	}
}

// TestEngine_aCancelKeepsTheResultOfACallThatEnded: a cancel while a
// round's calls run keeps the result of the call that ended; the next
// prompt gives the stopped call a cancelled result.
func TestEngine_aCancelKeepsTheResultOfACallThatEnded(t *testing.T) {
	t.Parallel()
	// Arrange
	slow := tacklr.NewTool(tacklr.ToolConfig{Name: "slow", Handler: func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "slow-ok", nil
	}})
	fast := tacklr.NewTool(tacklr.ToolConfig{Name: "fast", Handler: func(context.Context) (string, error) { return "fast-ok", nil }})
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		if testkit.LastMessage(msgs).Content == "next" {
			return testkit.Text(strings.Join(testkit.ToolResults(msgs), ", "))
		}
		return testkit.Calls(testkit.Call("slow", "slow", `{}`), testkit.Call("fast", "fast", `{}`))
	})
	e := engineOf(t, agent(model, slow, fast), nil)
	ctx := t.Context()
	id := create(t, e, session.CreateSession{})

	// Act
	cancelled := last(turn(t, e, id, func() error {
		sub := subscribe(t, e, id)
		if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
			return err
		}
		until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventToolResult })
		return e.Cancel(ctx, id)
	}))
	next := last(prompt(t, e, id, "next"))
	st, err := e.Status(ctx, id)

	// Assert
	if cancelled.FailKind != session.FailCancelled || next.Type != session.EventComplete || err != nil || st.Result != tacklr.CancelledToolResultContent+", fast-ok" {
		t.Fatalf("cancel %+v, next %+v, status %+v %v; want the slow call cancelled and the fast result kept", cancelled, next, st, err)
	}
}

// TestEngine_aCallThatWaitsOnASpecialistOrAJobGetsItsAnswer: the answer of
// a specialist a call waits on, and the output of a job one waits on, are
// their calls' results.
func TestEngine_aCallThatWaitsOnASpecialistOrAJobGetsItsAnswer(t *testing.T) {
	t.Parallel()
	// Arrange
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		if strings.Contains(msgs[0].Content, "Review strictly.") {
			return testkit.Text("reviewed")
		}
		if results := testkit.ToolResults(msgs); len(results) > 0 {
			return testkit.Text(strings.Join(results, " | "))
		}
		return testkit.Calls(
			testkit.Call("review", "spawn_specialist", `{"specialist":"reviewer","task_description_and_context":"check the change","block":true}`),
			testkit.Call("export", "export", `{}`),
		)
	})
	a := agent(model, schedule("export", "export", true))
	a.Specialists = []*tacklr.Specialist{{Name: "reviewer", Description: "Reviews.", Instructions: "Review strictly.", Model: model}}
	e := engineOf(t, a, map[string]session.JobHandler{"export": func(_ context.Context, task string) (string, error) { return "exported " + task, nil }})
	id := create(t, e, session.CreateSession{})

	// Act
	end := last(prompt(t, e, id, "check and export"))
	st, err := e.Status(t.Context(), id)

	// Assert
	got := strings.Split(st.Result, " | ")
	if end.Type != session.EventComplete || err != nil || len(got) != 2 || !strings.Contains(got[0], "reviewed") || got[1] != "exported q3" {
		t.Fatalf("end %+v, the model saw %q %v; want the specialist's answer and the job's output as their calls' results", end, got, err)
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

// TestEngine_aBackgroundJobsEndComesAsAMessage: while the finished turn
// waits on a background job, a prompt steers into its next reply, and the
// job's end (here, its failure) comes as a user message. A job a tool
// stops is not waited on, and its end is dropped.
func TestEngine_aBackgroundJobsEndComesAsAMessage(t *testing.T) {
	t.Parallel()
	// Arrange
	release := make(chan struct{})
	let := sync.OnceFunc(func() { close(release) })
	t.Cleanup(let)
	var e *engine.Engine
	var id session.ID
	var stoppedJob atomic.Value
	stop := tacklr.NewTool(tacklr.ToolConfig{Name: "stop", Handler: func(ctx context.Context, cc *tacklr.CallContext) (string, error) {
		jobs, err := e.Jobs(ctx, id)
		if err != nil || len(jobs) != 1 {
			return "", fmt.Errorf("jobs %v %w", jobs, err)
		}
		stoppedJob.Store(jobs[0].ID)
		return "stopped", cc.CancelJob(ctx, string(jobs[0].ID))
	}})
	var reqs requests
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		reqs.add(msgs)
		switch last := testkit.LastMessage(msgs); {
		case last.Content == "q3":
			return testkit.Text("never")
		case last.Content == "ci", last.Content == "hold":
			return testkit.Calls(testkit.Call(last.Content, last.Content, `{}`))
		case last.Role == message.RoleTool && last.ToolCallID == "hold":
			return testkit.Calls(testkit.Call("stop", "stop", `{}`))
		case last.Role == message.RoleTool:
			return testkit.Text("waiting")
		}
		return testkit.Text("saw: " + testkit.LastMessage(msgs).Content)
	})
	jobs := map[string]session.JobHandler{
		"ci": func(context.Context, string) (string, error) {
			<-release
			return "", errors.New("ci broke")
		},
		"hold": func(ctx context.Context, _ string) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		},
	}
	e = engineOf(t, agent(model, schedule("ci", "ci", false), schedule("hold", "hold", false), stop), jobs)
	ctx := t.Context()
	id = create(t, e, session.CreateSession{})

	// Act
	held := last(prompt(t, e, id, "hold"))
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, session.Prompt{Text: "ci"}); err != nil {
		t.Fatal(err)
	}
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventMessage && !ev.Delta })
	if err := e.Prompt(ctx, id, session.Prompt{Text: "meanwhile"}); err != nil {
		t.Fatal(err)
	}
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventMessage && !ev.Delta })
	let()
	end := last(untilEnd(t, sub))
	stoppedGone := eventually(func() bool {
		st, err := e.Status(ctx, stoppedJob.Load().(session.ID))
		return err == nil && st.State == session.Failed
	})

	// Assert
	if held.Type != session.EventComplete || !stoppedGone {
		t.Fatalf("the turn that stopped its job %+v, the job failed %v; want the turn ended without it and the job stopped", held, stoppedGone)
	}
	failure := fmt.Sprintf("Job %s (ci) failed:\nci broke", tacklr.ChildID(string(id), "ci", "ci", false))
	var lasts []string
	for _, req := range reqs.all() {
		lasts = append(lasts, req[len(req)-1])
	}
	if n := len(lasts); end.Type != session.EventComplete || n < 2 || lasts[n-2] != "meanwhile" || lasts[n-1] != failure {
		t.Fatalf("end %+v, each request's last message %q; want the steer in a reply, then the job's failure as a user message", end, lasts)
	}
}

// TestEngine_aParkedTurnLeavesItsBackgroundJobRunning: a turn parked on a
// question keeps its background job. Resumed, the finished turn waits for
// the job and ends with its result; closed while parked, the session stops
// the job.
func TestEngine_aParkedTurnLeavesItsBackgroundJobRunning(t *testing.T) {
	t.Parallel()
	for name, resumed := range map[string]bool{"resumed, the turn ends with the job's result": true, "closed while parked, the job is stopped": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			release := make(chan struct{})
			let := sync.OnceFunc(func() { close(release) })
			t.Cleanup(let)
			model := testkit.HTTPModel(t, func(ctx context.Context, msgs []*message.Message, _ []string, ch chan<- tacklr.LLMResponseChunk) {
				switch results := testkit.ToolResults(msgs); {
				case testkit.LastMessage(msgs).Content == "child-task":
					select {
					case <-release:
						ch <- testkit.Text("child-done")
					case <-ctx.Done():
					}
				case strings.Contains(testkit.LastMessage(msgs).Content, "child-done"):
					ch <- testkit.Text("saw the child")
				case len(results) == 0:
					ch <- testkit.Calls(testkit.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"child-task","block":false}`))
				case len(results) == 1:
					ch <- testkit.Calls(testkit.Call("ask1", "ask_user_choice", askArgs))
				default:
					ch <- testkit.Text("resumed")
				}
			})
			a := agent(model)
			a.Specialists = []*tacklr.Specialist{{Name: "researcher", Model: model}}
			e := engineOf(t, a, nil)
			ctx := t.Context()
			id := create(t, e, session.CreateSession{})
			parked := last(prompt(t, e, id, "go"))
			jobs, err := e.Jobs(ctx, id)
			if err != nil || len(jobs) != 1 {
				t.Fatalf("jobs while parked %+v %v; want the job kept", jobs, err)
			}

			// Act
			var got string
			stopped := false
			if resumed {
				sub := subscribe(t, e, id)
				if err := e.Resume(ctx, id, session.Resume{Responses: map[string][]byte{parked.MessageID: []byte(`{"selectionIdx":0}`)}}); err != nil {
					t.Fatal(err)
				}
				let()
				untilEnd(t, sub)
				st, err := e.Status(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				got = st.Result
			} else {
				if err := e.Close(ctx, id); err != nil {
					t.Fatal(err)
				}
				stopped = eventually(func() bool {
					_, err := e.Status(ctx, jobs[0].ID)
					return errors.Is(err, session.ErrNotFound)
				})
			}

			// Assert
			if resumed && got != "saw the child" {
				t.Fatalf("result %q; want the turn to end with the job's result", got)
			}
			if !resumed && !stopped {
				t.Fatal("the job still runs; want it stopped and closed with its parent")
			}
		})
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

// TestEngine_aTurnFailsWithWhy: a session the deployment cannot run, a
// refusal, the token limit, and a request the provider refuses as over the
// window again after the collapse each fail the turn with why.
func TestEngine_aTurnFailsWithWhy(t *testing.T) {
	t.Parallel()
	// Arrange
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		switch last := testkit.LastMessage(msgs).Content; {
		case last == "refuse":
			return testkit.Fail(session.ErrModelRefused)
		case last == "long":
			return testkit.Fail(session.ErrMaxTokens)
		case strings.Contains(last, "Summarize the entire message history"):
			return testkit.Text("summary")
		}
		return testkit.Fail(session.ErrContextLength)
	})
	a := agent(model)
	a.SessionScope = func(_ context.Context, id string) (brain.Scope, error) {
		if strings.HasPrefix(id, "unscoped-") {
			return brain.Scope{}, errors.New("no tenant for " + id)
		}
		return brain.Scope{}, nil
	}
	e := engineOf(t, a, nil)
	end := func(req session.CreateSession, text string) session.Event {
		t.Helper()
		return last(prompt(t, e, create(t, e, req), text))
	}

	// Act
	ends := map[string]session.Event{
		"nobody":    end(session.CreateSession{Specialist: "nobody"}, "go"),
		"no tenant": end(session.CreateSession{SessionID: session.ID("unscoped-" + uuid.NewString())}, "go"),
		"refuse":    end(session.CreateSession{}, "refuse"),
		"long":      end(session.CreateSession{}, "long"),
		"too long":  end(session.CreateSession{}, "too long"),
	}

	// Assert
	for name, ev := range map[string]session.Event{"nobody": ends["nobody"], "no tenant": ends["no tenant"]} {
		if ev.Type != session.EventError || !strings.Contains(ev.Fail, name) {
			t.Errorf("the turn of %s: %+v; want it failed naming why", name, ev)
		}
	}
	for text, kind := range map[string]session.FailKind{"refuse": session.FailRefused, "long": session.FailMaxTokens, "too long": session.FailContextLength} {
		if ends[text].FailKind != kind {
			t.Errorf("the turn of %q: %+v; want it failed as %q", text, ends[text], kind)
		}
	}
}

// TestEngine_aRequestOverTheWindowCollapsesItAndAsksAgainOnce: a request
// the provider refuses as over the context window collapses the window into
// a summary, and the model is asked again: the turn ends with its answer.
func TestEngine_aRequestOverTheWindowCollapsesItAndAsksAgainOnce(t *testing.T) {
	t.Parallel()
	// Arrange
	var refusals atomic.Int32
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		switch last := testkit.LastMessage(msgs).Content; {
		case strings.Contains(last, "Summarize the entire message history"):
			return testkit.Text("summary")
		case last == "too long" && refusals.Add(1) == 1:
			return testkit.Fail(session.ErrContextLength)
		default:
			return testkit.Text("re: " + last)
		}
	})
	e := engineOf(t, agent(model), nil)
	id := create(t, e, session.CreateSession{})
	prompt(t, e, id, "a")
	prompt(t, e, id, "b")

	// Act
	end := last(prompt(t, e, id, "too long"))
	st, err := e.Status(t.Context(), id)

	// Assert
	if end.Type != session.EventComplete || err != nil || st.Result != "re: too long" {
		t.Fatalf("end %+v, status %+v %v; want the answer after the collapse", end, st, err)
	}
}

// TestEngine_aTurnFailsOnAPromptOrAReplyItCannotCommit: a prompt the model
// cannot read, sent while a tool runs, fails the turn; so does a reply too
// large for the window.
func TestEngine_aTurnFailsOnAPromptOrAReplyItCannotCommit(t *testing.T) {
	t.Parallel()
	image := &message.Message{Role: message.RoleUser, ContentParts: []message.ContentPart{{Type: message.ContentTypeInputImage, FileData: &message.FileData{MIMEType: "image/png"}}}}
	for name, tc := range map[string]struct {
		window uint
		reply  tacklr.LLMResponseChunk
		want   string
	}{
		"an unreadable steer": {8192, testkit.Calls(testkit.Call("h1", "hold", `{}`)), "unsupported content type(s): image/png"},
		"a reply too large":   {6000, testkit.Text(strings.Repeat("w", 3000)), "the round needs"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			var e *engine.Engine
			var id session.ID
			hold := tacklr.NewTool(tacklr.ToolConfig{Name: "hold", Handler: func(ctx context.Context) (string, error) {
				return "held", e.Prompt(ctx, id, session.Prompt{UserMessage: image})
			}})
			model := testkit.TextHTTPModel(t, func(_ context.Context, _ []*message.Message, _ []string, ch chan<- tacklr.LLMResponseChunk) {
				ch <- tc.reply
			})
			a := agent(model, hold)
			a.MaxWindowSize = tc.window
			e = engineOf(t, a, nil)
			id = create(t, e, session.CreateSession{})

			// Act
			end := last(prompt(t, e, id, "go"))

			// Assert
			if end.Type != session.EventError || !strings.Contains(end.Fail, tc.want) {
				t.Fatalf("end %+v; want the turn failed with %q", end, tc.want)
			}
		})
	}
}

// TestEngine_aPromptsMCPServersAreItsTurnsAndOnesSentWhileParkedTheNextTurns:
// a prompt with an MCP server runs its turn with it, and fails it when the
// server is down. One sent while the turn is parked steers it, and its
// server is the next turn's.
func TestEngine_aPromptsMCPServersAreItsTurnsAndOnesSentWhileParkedTheNextTurns(t *testing.T) {
	t.Parallel()
	// Arrange
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) tacklr.LLMResponseChunk {
		if testkit.LastMessage(msgs).Content == "ask" {
			return testkit.Calls(testkit.Call("ask1", "ask_user_choice", askArgs))
		}
		return testkit.Text("ok")
	})
	e := engineOf(t, agent(model), nil)
	ctx := t.Context()
	down := []session.MCPServer{{Name: "remote", Type: "http", URL: "http://127.0.0.1:1/mcp"}}
	withDown, steered := create(t, e, session.CreateSession{}), create(t, e, session.CreateSession{})
	parked := last(prompt(t, e, steered, "ask"))

	// Act
	own := last(turn(t, e, withDown, func() error { return e.Prompt(ctx, withDown, session.Prompt{Text: "go", MCPServers: down}) }))
	steerErr := e.Prompt(ctx, steered, session.Prompt{Text: "steer", MCPServers: down})
	resumed := last(answer(t, e, steered, parked, `{"selectionIdx":0}`))
	next := last(prompt(t, e, steered, "next"))

	// Assert
	if own.Type != session.EventError || steerErr != nil || resumed.Type != session.EventComplete || next.Type != session.EventError {
		t.Fatalf("own turn %+v, steer %v, resumed %+v, next %+v; want the down server to fail its own turn and the next one, not the parked one", own, steerErr, resumed, next)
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
