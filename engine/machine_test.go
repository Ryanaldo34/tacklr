package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// probe is a session's state, its mailbox, and every step it asked for.
type probe struct {
	st      *sessionState
	mail    []session.Wake
	reqs    []string
	events  []session.Event
	cancels []session.ID
	starts  []string
	spans   []string
	commits []tacklr.CommitIn
	last    request
}

// drive posts mail to st and starts a run of it.
func drive(st *sessionState, mail ...session.Wake) *probe {
	p := &probe{st: st, mail: mail}
	return p.feed(input{Run: true})
}

// post puts ws in the session's mailbox.
func (p *probe) post(ws ...session.Wake) *probe {
	p.mail = append(p.mail, ws...)
	return p
}

// feed advances the session with each input in turn. A take gets the
// wakes the session takes from its mailbox, as the runtime gives them; a
// blocking take with none there suspends, and the input is not fed.
func (p *probe) feed(ins ...input) *probe {
	for _, in := range ins {
		if p.last.Kind == reqTake {
			if in.Wakes = p.take(); len(in.Wakes) == 0 && p.last.Block {
				continue
			}
		}
		effects, req := p.st.advance(in)
		for _, ef := range effects {
			switch {
			case ef.Emit != nil:
				p.events = append(p.events, *ef.Emit)
			case ef.Start != nil:
				p.starts = append(p.starts, ef.Start.ID)
			case ef.Cancel != "":
				p.cancels = append(p.cancels, ef.Cancel)
			default:
				p.spans = append(p.spans, ef.EndTurn)
			}
		}
		kind := string(req.Kind)
		if req.Block {
			kind += "!"
		}
		if req.Kind == reqCommit {
			p.commits = append(p.commits, req.Commit)
		}
		p.reqs, p.last = append(p.reqs, kind), req
	}
	return p
}

// take takes the wakes the session takes from its mailbox now.
func (p *probe) take() []session.Wake {
	var taken, kept []session.Wake
	more := true
	for _, w := range p.mail {
		if !more {
			kept = append(kept, w)
			continue
		}
		var take bool
		if take, more = p.st.takes(w); take {
			taken = append(taken, w)
		} else {
			kept = append(kept, w)
		}
	}
	p.mail = kept
	return taken
}

// to feeds empty results (a commit that succeeded, the mailbox) until the
// session asks for a step of kind.
func (p *probe) to(kind requestKind) *probe {
	for range 20 {
		if p.last.Kind == kind {
			return p
		}
		if p.last.Kind == reqTake && p.last.Block && len(p.mail) == 0 {
			panic("the session suspended before it asked for " + string(kind))
		}
		p.feed(input{})
	}
	panic("the session never asked for " + string(kind))
}

// settle runs the session until it suspends: it waits on an empty
// mailbox.
func (p *probe) settle() *probe {
	for range 20 {
		if p.last.Kind == reqTake && p.last.Block && len(p.mail) == 0 {
			return p
		}
		p.feed(input{})
	}
	panic("the session never suspended")
}

// end is the last event the session emitted.
func (p *probe) end() session.Event {
	if len(p.events) == 0 {
		return session.Event{}
	}
	return p.events[len(p.events)-1]
}

func wake(kind string) session.Wake { return session.Wake{Kind: kind} }

func said(text string) session.Wake {
	return session.Wake{Kind: session.WakePrompt, Prompt: session.Prompt{UserMessage: &message.Message{Role: message.RoleUser, Content: text}}}
}

func answered(id, value string) session.Wake {
	return session.Wake{Kind: session.WakeResume, Resume: session.Resume{Responses: map[string][]byte{id: []byte(value)}}}
}

func jobDone(job, out string, failed bool) session.Wake {
	return session.Wake{Kind: session.WakeJob, Job: session.JobEnd{ID: session.ID(job), Result: session.JobResult{Output: out, Failed: failed}}}
}

func text(answer string) input { return input{Reply: tacklr.Reply{Result: answer}} }

func reply(ids ...string) input {
	calls := make([]message.ToolCall, len(ids))
	for i, id := range ids {
		calls[i] = message.ToolCall{ID: id, Name: id}
	}
	return input{Reply: tacklr.Reply{Calls: calls}}
}

func ran(calls ...tacklr.Call) input { return input{Calls: calls} }

func call(id string) tacklr.Call { return tacklr.NewCall(message.ToolCall{ID: id, Name: id}, 0) }

func done(id string) tacklr.Call {
	c := call(id)
	c.Done = true
	return c
}

func parked(id string) tacklr.Call {
	c := call(id)
	c.Park = &tacklr.Park{InterruptID: id}
	return c
}

func awaiting(id, job string) tacklr.Call {
	c := call(id)
	c.Await, c.Starts = job, []tacklr.JobStart{{ID: job, Name: "ci"}}
	return c
}

func startsJob(id, job string) tacklr.Call {
	c := done(id)
	c.Starts = []tacklr.JobStart{{ID: job, Name: "ci"}}
	return c
}

func failed(id string, err error) tacklr.Call {
	c := call(id)
	c.Err = err
	return c
}

func fresh() *sessionState { return newState("s", session.Identity{}, nil, nil) }

// TestAdvance_aPromptCommitsAsksTheModelAndEndsWithItsAnswer: a prompt
// starts a turn: its span, its commit, the wakes queued, the model's
// answer committed, and the end; then the session waits for a wake.
func TestAdvance_aPromptCommitsAsksTheModelAndEndsWithItsAnswer(t *testing.T) {
	t.Parallel()
	// Act
	p := drive(fresh(), said("hi")).to(reqInfer).feed(text("hello")).settle()

	// Assert
	want := []string{"take!", "begin", "commit", "take", "infer", "commit", "take", "take!"}
	if !slices.Equal(p.reqs, want) || p.end().Type != session.EventComplete || !slices.Equal(p.spans, []string{telemetry.OutcomeOK}) {
		t.Fatalf("steps %v, end %+v, spans %v; want %v, the end, and one ok span", p.reqs, p.end(), p.spans, want)
	}
	if st := p.st.status(); st.State != session.Complete || st.Result != "hello" {
		t.Fatalf("status %+v; want it complete with the answer", st)
	}
}

// TestAdvance_aParkedTurnWaitsAndGoesOnWithItsAnswer: a turn parks on its
// call and waits; a prompt meanwhile steers it, the answer runs the call,
// and the steer is committed before the model's next request.
func TestAdvance_aParkedTurnWaitsAndGoesOnWithItsAnswer(t *testing.T) {
	t.Parallel()
	// Arrange
	p := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1", "c2"), ran(parked("c1"), done("c2")))
	park, waiting := p.end(), p.st.status()

	// Act
	p.post(said("steer"), answered("c1", "yes")).to(reqTools)
	answer := string(p.last.Calls[0].Answer)
	p.feed(ran(done("c1"))).to(reqInfer)

	// Assert
	if park.Type != session.EventInterrupt || park.MessageID != "c1" || !waiting.Waiting || p.spans[0] != telemetry.OutcomeYield {
		t.Fatalf("park %+v, status %+v, spans %v; want the turn parked on c1", park, waiting, p.spans)
	}
	last := p.commits[len(p.commits)-1]
	if answer != "yes" || len(last.Users) != 1 || last.Users[0].Content != "steer" {
		t.Fatalf("the call ran with %q, the last commit %+v; want the answer, then the steer", answer, last)
	}
}

// TestAdvance_aSecondParkInARoundWaitsForTheFirstsAnswer: a turn parks on
// one call at a time: a call that parks after the first runs again once
// the first is answered.
func TestAdvance_aSecondParkInARoundWaitsForTheFirstsAnswer(t *testing.T) {
	t.Parallel()
	// Act
	p := drive(fresh(), said("go")).to(reqInfer).feed(reply("g1", "g2"), ran(parked("g1"), parked("g2"))).post(answered("g1", "y")).to(reqTools)
	rerun := len(p.last.Calls)
	p.feed(ran(done("g1"), parked("g2"))).post(answered("g2", "y")).to(reqTools)
	second := p.last.Calls
	p.feed(ran(done("g2"))).to(reqInfer)

	// Assert
	var parks []string
	for _, ev := range p.events {
		if ev.Type == session.EventInterrupt {
			parks = append(parks, ev.MessageID)
		}
	}
	if !slices.Equal(parks, []string{"g1", "g2"}) || rerun != 2 || len(second) != 1 || second[0].Key() != "g2" {
		t.Fatalf("parks %v, %d calls after the first answer, then %v; want g1 then g2, both run again, then g2 alone", parks, rerun, second)
	}
}

// TestAdvance_aResumeWhileTheTurnRunsWaitsForItsPark: a resume that comes
// while the turn runs stays in the mailbox, and answers the park once the
// turn parks.
func TestAdvance_aResumeWhileTheTurnRunsWaitsForItsPark(t *testing.T) {
	t.Parallel()
	// Act
	p := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1"), ran(done("c1"))).post(answered("c2", "early")).to(reqInfer)
	held := len(p.mail)
	p.feed(reply("c2"), ran(parked("c2"))).to(reqTools)

	// Assert
	if held != 1 || string(p.last.Calls[0].Answer) != "early" {
		t.Fatalf("%d wakes held, then %+v; want the resume held, then c2 run with its answer", held, p.last)
	}
}

// TestAdvance_anAnswerToNoParkedCallFailsTheTurn: an answer in place of
// the parked call's, beside it, to a session that is not parked, or with
// no id fails the turn.
func TestAdvance_anAnswerToNoParkedCallFailsTheTurn(t *testing.T) {
	t.Parallel()
	parkedOn := func(w session.Wake) *probe {
		return drive(fresh(), said("go")).to(reqInfer).feed(reply("c1"), ran(parked("c1"))).post(w).settle()
	}
	both := session.Wake{Kind: session.WakeResume, Resume: session.Resume{Responses: map[string][]byte{"c1": nil, "nope": nil}}}
	for name, p := range map[string]*probe{
		"in place of the parked call's":   parkedOn(answered("nope", "y")),
		"beside the parked call's":        parkedOn(both),
		"to a session that is not parked": drive(fresh(), answered("nope", "y")).settle(),
		"without an id":                   drive(fresh(), answered("", "y")).settle(),
	} {
		if end := p.end(); end.Type != session.EventError || !strings.Contains(end.Fail, "no tool call id found for interrupt") {
			t.Errorf("%s: end %+v; want the turn failed on the unknown answer", name, end)
		}
	}
}

// TestAdvance_aCancelFailsTheTurnWhereverItIs: a cancel fails the turn as
// cancelled while its model answers, while a tool runs, while a call waits
// on its job, while the finished turn waits on its background job, and
// while it is parked, and stops the session's jobs. The prompts queued
// before it go with the turn; one after it is the next turn's. While idle
// it makes no event.
func TestAdvance_aCancelFailsTheTurnWhereverItIs(t *testing.T) {
	t.Parallel()
	cancel := wake(session.WakeCancel)
	asking := func() *probe { return drive(fresh(), said("go")).to(reqInfer) }
	for name, tc := range map[string]struct {
		p    *probe
		jobs []session.ID
	}{
		"its model request": {asking().post(cancel).feed(input{Err: context.Canceled}).settle(), nil},
		"a tool":            {asking().post(cancel).feed(reply("c1"), ran(failed("c1", context.Canceled))).settle(), nil},
		"a call waiting on its job": {
			asking().feed(reply("c1"), ran(awaiting("c1", "j1"))).post(cancel).feed(input{}), []session.ID{"j1"},
		},
		"a finished turn waiting on its job": {
			asking().feed(reply("c1"), ran(startsJob("c1", "j1"))).to(reqInfer).feed(text("waiting")).to(reqTake).feed(input{}).post(cancel).feed(input{}),
			[]session.ID{"j1"},
		},
		"a parked turn": {asking().feed(reply("c1"), ran(parked("c1"))).post(cancel).feed(input{}), nil},
	} {
		if end := tc.p.end(); end.FailKind != session.FailCancelled || !slices.Equal(tc.p.cancels, tc.jobs) || len(tc.p.st.Jobs) != 0 {
			t.Errorf("%s: end %+v, jobs stopped %v; want the turn cancelled and %v stopped", name, end, tc.p.cancels, tc.jobs)
		}
	}
	next := asking().post(said("steer"), cancel, said("next")).feed(input{Err: context.Canceled}).to(reqCommit)
	if users := next.last.Commit.Users; len(users) != 1 || users[0].Content != "next" {
		t.Fatalf("the turn after the cancel committed %+v; want only the prompt sent after it", users)
	}
	idle := drive(fresh(), cancel).feed(input{})
	if len(idle.events) != 0 || idle.last.Kind != reqTake {
		t.Fatalf("an idle cancel made %+v, then %s; want nothing, then a wait", idle.events, idle.last.Kind)
	}
}

// TestAdvance_aJobsEndIsItsCallsResultOrAMessage: the end of a job a call
// waits on is the call's next run; a background job's end, while the
// finished turn waits on it or while the turn is parked, and a prompt,
// come as user messages; the end of a job the session does not run is
// dropped; a call that stops a job stops it, and the turn does not wait
// on it.
func TestAdvance_aJobsEndIsItsCallsResultOrAMessage(t *testing.T) {
	t.Parallel()
	// Act
	p := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1"), ran(awaiting("c1", "j1"))).post(jobDone("j1", "built", false)).to(reqTools)
	waited := p.last.Calls[0].JobEnd
	p.feed(ran(startsJob("c1", "j2"))).to(reqInfer).feed(text("waiting")).to(reqTake).feed(input{})
	waiting := p.last
	p.post(jobDone("gone", "late", false)).feed(input{})
	dropped := p.last
	p.post(said("meanwhile"), jobDone("j2", "broke", true)).to(reqCommit)
	inbox := p.last.Commit.Users

	parkedJob := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1", "c2"), ran(parked("c1"), startsJob("c2", "j4"))).post(jobDone("j4", "out", false)).feed(input{})

	stop := done("c2")
	stop.Cancels = []string{"j3"}
	q := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1"), ran(startsJob("c1", "j3"))).to(reqInfer).feed(reply("c2"), ran(stop)).to(reqInfer).feed(text("done")).settle()

	// Assert
	if waited == nil || waited.Output != "built" || !waiting.Block || !dropped.Block {
		t.Fatalf("the waited call's result %+v, then waits %+v and %+v; want the job's output, then a wait on j2 that a stray end does not end", waited, waiting, dropped)
	}
	if len(inbox) != 2 || inbox[0].Content != "meanwhile" || inbox[1].Content != "Job j2 (ci) failed:\nbroke" {
		t.Fatalf("committed %+v; want the steer, then the job's failure as user messages", inbox)
	}
	if len(parkedJob.st.Inbox) != 1 || len(parkedJob.st.Jobs) != 0 || parkedJob.last.Kind != reqTake {
		t.Fatalf("inbox %+v, jobs %+v; want the parked turn's job ended into its inbox", parkedJob.st.Inbox, parkedJob.st.Jobs)
	}
	if !slices.Equal(q.cancels, []session.ID{"j3"}) || q.end().Type != session.EventComplete {
		t.Fatalf("stopped %v, end %+v; want j3 stopped and the turn ended without it", q.cancels, q.end())
	}
}

// TestAdvance_aCloseEndsTheSessionOnceItsTurnDidAndCleansUpOnce: a close
// while the turn runs waits for it; a close while parked stops the parked
// turn's jobs. Either way the session ends, then cleans up, once.
func TestAdvance_aCloseEndsTheSessionOnceItsTurnDidAndCleansUpOnce(t *testing.T) {
	t.Parallel()
	// Act
	running := drive(fresh(), said("go")).to(reqInfer).post(wake(session.WakeClose)).feed(text("hi")).settle()
	parkedTurn := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1", "c2"), ran(parked("c1"), startsJob("c2", "j1"))).post(wake(session.WakeClose)).settle()
	parkedTurn.post(wake(session.WakeClose), said("late")).settle()

	// Assert
	want := []string{"take!", "end", "clean", "take!"}
	if got := running.reqs[len(running.reqs)-4:]; running.end().Type != session.EventComplete || !slices.Equal(got, want) {
		t.Fatalf("closed while running: end %+v, then %v; want the turn ended, then %v", running.end(), got, want)
	}
	if got := parkedTurn.reqs[len(parkedTurn.reqs)-5:]; !slices.Equal(got, []string{"end", "clean", "take!", "take!", "take!"}) || !slices.Equal(parkedTurn.cancels, []session.ID{"j1"}) {
		t.Fatalf("closed while parked: %v, stopped %v; want it ended, cleaned once, its job stopped, and the late wakes taken for nothing", got, parkedTurn.cancels)
	}
}

// TestAdvance_aTaskSessionEndsWithItsTurnAndTellsItsParent: a task
// session ends with its turn and tells its parent its answer or failure; a
// worker's runs its job on the prompt. A close after the end cleans it up.
func TestAdvance_aTaskSessionEndsWithItsTurnAndTellsItsParent(t *testing.T) {
	t.Parallel()
	task := func(worker string) *sessionState {
		return newState("s", session.Identity{Parent: "p", Task: true, Worker: worker}, nil, nil)
	}
	worker := func() *probe { return drive(task("ci"), said("main")).to(reqJob) }
	for name, tc := range map[string]struct {
		p      *probe
		output string
		failed bool
	}{
		"an answer":          {drive(task(""), said("go")).to(reqInfer).feed(text("done")), "done", false},
		"a failure":          {drive(task(""), said("go")).to(reqInfer).feed(input{Err: errors.New("broke")}), "broke", true},
		"a worker":           {worker().feed(input{Out: "built"}), "built", false},
		"a worker failing":   {worker().feed(input{Err: errors.New("broke")}), "broke", true},
		"a worker cancelled": {worker().post(wake(session.WakeCancel)).feed(input{Err: context.Canceled}), "context canceled", true},
	} {
		tc.p.to(reqDeliver)
		if got := tc.p.last.Delivery; got.ID != "s" || got.Result.Output != tc.output || got.Result.Failed != tc.failed {
			t.Errorf("%s: delivered %+v; want %q, failed %v", name, got, tc.output, tc.failed)
		}
	}
	w := worker()
	asked := w.last
	w.feed(input{Out: "built"}).settle().post(wake(session.WakeClose)).settle()
	if asked.Job != "ci" || asked.Task != "main" || !slices.Equal(w.reqs[len(w.reqs)-5:], []string{"end", "deliver", "take!", "clean", "take!"}) {
		t.Fatalf("the worker asked for %+v, then %v; want its job on the prompt, its end delivered, then a cleanup on the close", asked, w.reqs)
	}
}

// TestAdvance_aCommitThatFailsFailsTheTurn: a commit the harness refuses
// fails the turn with its error.
func TestAdvance_aCommitThatFailsFailsTheTurn(t *testing.T) {
	t.Parallel()
	// Act
	p := drive(fresh(), said("go")).to(reqCommit).feed(input{Err: errors.New("unsupported content")})

	// Assert
	if end := p.end(); end.Type != session.EventError || end.Fail != "unsupported content" || p.last.Kind != reqTake {
		t.Fatalf("end %+v, then %s; want the turn failed and the session waiting", end, p.last.Kind)
	}
}

// TestAdvance_theHostsStateAndMCPServersGoWithTheirTurn: a prompt's state
// goes in its turn's first commit, and a resume's in its own; a prompt's
// MCP servers are its turn's, and those of a prompt that steers a parked
// turn are the next turn's.
func TestAdvance_theHostsStateAndMCPServersGoWithTheirTurn(t *testing.T) {
	t.Parallel()
	// Arrange
	withMCP := func(text, server string) session.Wake {
		w := said(text)
		w.Prompt.MCPServers = []session.MCPServer{{Name: server}}
		return w
	}
	stateful := said("go")
	stateful.Prompt.State = map[string]any{"k": "prompt"}
	resume := answered("c1", "")
	resume.Resume.State = map[string]any{"k": "resume"}

	// Act
	p := drive(fresh(), stateful).to(reqCommit)
	promptState := p.last.Commit.State
	p.to(reqInfer).feed(reply("c1"), ran(parked("c1"))).post(resume).to(reqCommit)
	resumeState := p.last.Commit.State
	q := drive(fresh(), withMCP("ask", "first")).to(reqInfer).feed(reply("c1"), ran(parked("c1")))
	first := q.st.MCP[0].Name
	q.post(withMCP("steer", "second"), answered("c1", "y")).to(reqTools)
	resumed := q.st.MCP[0].Name
	q.feed(ran(done("c1"))).to(reqInfer).feed(text("ok")).settle().post(said("next")).to(reqBegin)

	// Assert
	if promptState["k"] != "prompt" || resumeState["k"] != "resume" {
		t.Fatalf("states committed %v then %v; want the prompt's, then the resume's", promptState, resumeState)
	}
	if first != "first" || resumed != "first" || q.st.MCP[0].Name != "second" {
		t.Fatalf("MCP servers %q, after the resume %q, next turn %q; want first, first, second", first, resumed, q.st.MCP[0].Name)
	}
}

// TestAdvance_aRunGoesOnWithTheTurnASuspendStopped: a session suspended
// while its turn waits on a job goes on, from its state as JSON, with that
// turn in a span of its own.
func TestAdvance_aRunGoesOnWithTheTurnASuspendStopped(t *testing.T) {
	t.Parallel()
	// Arrange
	p := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1"), ran(awaiting("c1", "j1")))
	raw, err := json.Marshal(p.st)
	var st sessionState
	if err == nil {
		err = json.Unmarshal(raw, &st)
	}
	if err != nil {
		t.Fatal(err)
	}

	// Act
	q := drive(&st, jobDone("j1", "built", false))
	begun := q.last
	q.to(reqTools)

	// Assert
	if begun.Kind != reqBegin || begun.Turn.Kind != "continue" || q.last.Calls[0].JobEnd.Output != "built" {
		t.Fatalf("the run began %+v, then %+v; want a continue span, then the call run with its job's end", begun, q.last)
	}
}

// TestStatus_namesTheSessionsKindAndHowItsTurnEnded: a session's status
// names its kind and its turn's state, and a turn's outcome how it ended.
func TestStatus_namesTheSessionsKindAndHowItsTurnEnded(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		state   sessionState
		status  session.Status
		outcome string
	}{
		"a parked specialist": {
			sessionState{SessionID: "s", Identity: session.Identity{Specialist: "r", Parent: "p"}, Phase: phaseParked},
			session.Status{ID: "s", Parent: "p", Specialist: "r", Kind: session.KindSpecialist, State: session.Running, Waiting: true},
			telemetry.OutcomeYield,
		},
		"a worker that failed": {
			sessionState{SessionID: "s", Identity: session.Identity{Worker: "ci"}, Terminal: session.Failed, Err: errors.New("broke")},
			session.Status{ID: "s", Specialist: "ci", Kind: session.KindWorker, State: session.Failed},
			telemetry.OutcomeError,
		},
		"a cancelled turn": {
			sessionState{SessionID: "s", Terminal: session.Failed, Err: context.Canceled},
			session.Status{ID: "s", State: session.Failed},
			telemetry.OutcomeCancelled,
		},
		"a closed session": {
			sessionState{SessionID: "s", Phase: phaseClosed, Result: "r"},
			session.Status{ID: "s", State: session.Complete, Result: "r"},
			telemetry.OutcomeOK,
		},
	} {
		if status, outcome := tc.state.status(), tc.state.outcome(); status != tc.status || outcome != tc.outcome {
			t.Errorf("%s: status %+v, outcome %q; want %+v, %q", name, status, outcome, tc.status, tc.outcome)
		}
	}
}
