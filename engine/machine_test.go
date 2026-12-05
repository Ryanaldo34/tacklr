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

// probe is a session's state, its mailbox, every step it asked for, and
// what the runner would do for it.
type probe struct {
	st        *sessionState
	mail      []Wake
	reqs      []string
	events    []session.Event
	cancels   []session.ID
	starts    []string
	delivered []tacklr.JobEnd
	cleans    int
	spans     []string
	commits   []tacklr.CommitIn
	last      request
}

// drive posts mail to st, which waits on the step it asks for.
func drive(st *sessionState, mail ...Wake) *probe {
	p := &probe{st: st, mail: mail}
	p.ask(st.Next)
	return p
}

// post puts ws in the session's mailbox.
func (p *probe) post(ws ...Wake) *probe {
	p.mail = append(p.mail, ws...)
	return p
}

// ask records r, the step the session asks for.
func (p *probe) ask(r request) {
	kind := string(r.Kind)
	if r.Block {
		kind += "!"
	}
	if r.Kind == reqCommit {
		p.commits = append(p.commits, r.Commit)
	}
	p.reqs, p.last = append(p.reqs, kind), r
}

// feed advances the session with each input in turn, and carries out its
// effects. A take gets the wakes the session takes from its mailbox, as
// the runtime gives them; a blocking take with none there suspends, and
// the input is not fed.
func (p *probe) feed(ins ...input) *probe {
	for _, in := range ins {
		if p.last.Kind == reqTake {
			if in.Wakes = p.take(); len(in.Wakes) == 0 && p.last.Block {
				continue
			}
		}
		for _, out := range p.st.advance(in) {
			switch {
			case out.Emit != nil:
				p.events = append(p.events, *out.Emit)
			case out.Begin == nil:
				p.spans = append(p.spans, out.EndTurn)
			}
		}
		for _, ef := range p.st.Pending {
			switch {
			case ef.Start != nil:
				p.starts = append(p.starts, ef.Start.ID)
			case ef.Cancel != "":
				p.cancels = append(p.cancels, ef.Cancel)
			case ef.Deliver != nil:
				p.delivered = append(p.delivered, *ef.Deliver)
			case ef.Clean:
				p.cleans++
			}
		}
		p.st.Pending = nil
		p.ask(p.st.Next)
	}
	return p
}

// take takes the wakes the session takes from its mailbox now.
func (p *probe) take() []Wake {
	var taken []Wake
	for len(p.mail) > 0 {
		w := p.mail[0]
		p.mail, taken = p.mail[1:], append(taken, w)
		if !p.st.more(w) {
			break
		}
	}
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

func wake(kind string) Wake { return Wake{Kind: kind} }

func said(text string) Wake {
	return Wake{Kind: WakePrompt, Prompt: Prompt{UserMessage: &message.Message{Role: message.RoleUser, Content: text}}}
}

func answered(id, value string) Wake {
	return Wake{Kind: WakeResume, Resume: Resume{Responses: map[string][]byte{id: []byte(value)}}}
}

func jobDone(job, out string, failed bool) Wake {
	return Wake{Kind: WakeJob, Job: tacklr.JobEnd{Job: tacklr.Job{ID: job, Name: "ci"}, Output: out, Failed: failed}}
}

func text(answer string) input { return input{Round: &tacklr.Round{Result: answer}} }

func reply(ids ...string) input {
	r := &tacklr.Round{}
	for _, id := range ids {
		r.Calls = append(r.Calls, call(id))
	}
	return input{Round: r}
}

func ran(calls ...tacklr.Call) input { return input{Calls: calls} }

func call(id string) tacklr.Call {
	return tacklr.Call{In: tacklr.CallIn{Tool: message.ToolCall{ID: id, Name: id}}}
}

func done(id string) tacklr.Call {
	c := call(id)
	c.Out.Result = &message.Message{Role: message.RoleTool, ToolCallID: id}
	return c
}

func parked(id string) tacklr.Call {
	c := call(id)
	c.Out.Park = &tacklr.Park{InterruptID: id}
	return c
}

func awaiting(id, job string) tacklr.Call {
	c := call(id)
	c.Out.Await, c.Out.Starts = job, []tacklr.JobStart{{ID: job, Name: "ci"}}
	return c
}

func startsJob(id, job string) tacklr.Call {
	c := done(id)
	c.Out.Starts = []tacklr.JobStart{{ID: job, Name: "ci"}}
	return c
}

func failed(id string, err error) tacklr.Call {
	c := call(id)
	c.Err = err
	return c
}

func fresh() *sessionState { return newState("s", Identity{}, nil, nil) }

// TestAdvance_aPromptCommitsAsksTheModelAndEndsWithItsAnswer: a prompt
// starts a turn: its span, its commit, the wakes queued, the model's
// answer committed, and the end; then the session waits for a wake.
func TestAdvance_aPromptCommitsAsksTheModelAndEndsWithItsAnswer(t *testing.T) {
	t.Parallel()
	// Act
	p := drive(fresh(), said("hi")).to(reqInfer).feed(text("hello")).settle()

	// Assert
	want := []string{"take!", "commit", "take", "infer", "commit", "take", "take!"}
	if !slices.Equal(p.reqs, want) || p.end().Type != session.EventComplete || !slices.Equal(p.spans, []string{telemetry.OutcomeOK}) {
		t.Fatalf("steps %v, end %+v, spans %v; want %v, the end, and one ok span", p.reqs, p.end(), p.spans, want)
	}
	if st := p.st.status(); st.State != Complete || st.Result != "hello" {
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
	answer := string(p.last.Calls[0].In.Answers[0])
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

// TestAdvance_eachParkOfAReplyIsAskedInTurn: each call of a reply that
// parks keeps its park; the turn asks them one at a time, in call order,
// and an answer runs only the call it answers.
func TestAdvance_eachParkOfAReplyIsAskedInTurn(t *testing.T) {
	t.Parallel()
	// Act
	p := drive(fresh(), said("go")).to(reqInfer).feed(reply("g1", "g2"), ran(parked("g1"), parked("g2"))).post(answered("g1", "y")).to(reqTools)
	first := p.last.Calls
	p.feed(ran(done("g1"))).post(answered("g2", "y")).to(reqTools)
	second := p.last.Calls
	p.feed(ran(done("g2"))).to(reqInfer)

	// Assert
	var parks []string
	for _, ev := range p.events {
		if ev.Type == session.EventInterrupt {
			parks = append(parks, ev.MessageID)
		}
	}
	if !slices.Equal(parks, []string{"g1", "g2"}) || len(first) != 1 || first[0].In.Tool.ID != "g1" || len(second) != 1 || second[0].In.Tool.ID != "g2" {
		t.Fatalf("parks %v, runs %v then %v; want g1 then g2 asked, each run alone once answered", parks, first, second)
	}
}

// TestAdvance_aResumeWhileTheTurnRunsWaitsForItsPark: a resume that comes
// while the turn runs is held, and answers the park once the turn parks.
func TestAdvance_aResumeWhileTheTurnRunsWaitsForItsPark(t *testing.T) {
	t.Parallel()
	// Act
	p := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1"), ran(done("c1"))).post(answered("c2", "early")).to(reqInfer)
	held := len(p.st.Held)
	p.feed(reply("c2"), ran(parked("c2"))).to(reqTools)

	// Assert
	if held != 1 || string(p.last.Calls[0].In.Answers[0]) != "early" {
		t.Fatalf("%d wakes held, then %+v; want the resume held, then c2 run with its answer", held, p.last)
	}
}

// TestAdvance_anAnswerToNoParkedCallFailsTheTurn: an answer in place of
// the parked call's, beside it, to a session that is not parked, or with
// no id fails the turn.
func TestAdvance_anAnswerToNoParkedCallFailsTheTurn(t *testing.T) {
	t.Parallel()
	parkedOn := func(w Wake) *probe {
		return drive(fresh(), said("go")).to(reqInfer).feed(reply("c1"), ran(parked("c1"))).post(w).settle()
	}
	both := Wake{Kind: WakeResume, Resume: Resume{Responses: map[string][]byte{"c1": nil, "nope": nil}}}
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
	cancel := wake(WakeCancel)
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
	waited := p.last.Calls[0].In.JobEnd
	p.feed(ran(startsJob("c1", "j2"))).to(reqInfer).feed(text("waiting")).to(reqTake).feed(input{})
	waiting := p.last
	p.post(jobDone("gone", "late", false)).feed(input{})
	dropped := p.last
	p.post(said("meanwhile"), jobDone("j2", "broke", true)).to(reqCommit)
	inbox := p.last.Commit.Users

	parkedJob := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1", "c2"), ran(parked("c1"), startsJob("c2", "j4"))).post(jobDone("j4", "out", false)).feed(input{})

	stop := done("c2")
	stop.Out.Cancels = []string{"j3"}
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
// while the turn runs waits for it to end; a close while parked stops
// the parked turn's jobs. Either way the session ends and cleans up once,
// and takes later wakes for nothing.
func TestAdvance_aCloseEndsTheSessionOnceItsTurnDidAndCleansUpOnce(t *testing.T) {
	t.Parallel()
	// Act
	running := drive(fresh(), said("go")).to(reqInfer).post(wake(WakeClose)).feed(text("hi")).settle()
	parkedTurn := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1", "c2"), ran(parked("c1"), startsJob("c2", "j1"))).post(wake(WakeClose)).settle()
	parkedTurn.post(wake(WakeClose), said("late")).settle()

	// Assert
	if running.end().Type != session.EventComplete || running.cleans != 1 || !running.st.Ended {
		t.Fatalf("closed while running: end %+v, %d cleanups; want the turn ended, then one cleanup", running.end(), running.cleans)
	}
	if parkedTurn.cleans != 1 || !slices.Equal(parkedTurn.cancels, []session.ID{"j1"}) || parkedTurn.st.status().State != Complete {
		t.Fatalf("closed while parked: %d cleanups, stopped %v; want one cleanup, its job stopped, and the session complete", parkedTurn.cleans, parkedTurn.cancels)
	}
}

// TestAdvance_aTaskSessionEndsWithItsTurnAndTellsItsParent: a task
// session ends with its turn and tells its parent its answer or failure; a
// Run specialist's runs on the prompt. A close after the end cleans it up.
func TestAdvance_aTaskSessionEndsWithItsTurnAndTellsItsParent(t *testing.T) {
	t.Parallel()
	task := func(runs bool) *sessionState {
		st := newState("s", Identity{Specialist: "ci", Parent: "p", Task: true}, nil, nil)
		st.runs = runs
		return st
	}
	worker := func() *probe { return drive(task(true), said("main")).to(reqRun) }
	for name, tc := range map[string]struct {
		p      *probe
		output string
		failed bool
	}{
		"an answer":          {drive(task(false), said("go")).to(reqInfer).feed(text("done")), "done", false},
		"a failure":          {drive(task(false), said("go")).to(reqInfer).feed(input{Err: errors.New("broke")}), "broke", true},
		"a worker":           {worker().feed(input{Out: "built"}), "built", false},
		"a worker failing":   {worker().feed(input{Err: errors.New("broke")}), "broke", true},
		"a worker cancelled": {worker().post(wake(WakeCancel)).feed(input{Err: context.Canceled}).settle(), "context canceled", true},
	} {
		tc.p.settle()
		if len(tc.p.delivered) != 1 {
			t.Fatalf("%s: delivered %+v; want one end", name, tc.p.delivered)
		}
		if got := tc.p.delivered[0]; got.ID != "s" || got.Name != "ci" || got.Output != tc.output || got.Failed != tc.failed {
			t.Errorf("%s: delivered %+v; want %q, failed %v", name, got, tc.output, tc.failed)
		}
	}
	w := worker()
	asked := w.last
	w.feed(input{Out: "built"}).settle().post(wake(WakeClose)).settle()
	if asked.Task != "main" || len(w.delivered) != 1 || w.cleans != 1 {
		t.Fatalf("the worker asked for %+v, delivered %d ends, cleaned up %d times; want its job on the prompt, its end delivered, then a cleanup on the close", asked, len(w.delivered), w.cleans)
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
	withMCP := func(text, server string) Wake {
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
	q.feed(ran(done("c1"))).to(reqInfer).feed(text("ok")).settle().post(said("next")).to(reqCommit)

	// Assert
	if promptState["k"] != "prompt" || resumeState["k"] != "resume" {
		t.Fatalf("states committed %v then %v; want the prompt's, then the resume's", promptState, resumeState)
	}
	if first != "first" || resumed != "first" || q.st.MCP[0].Name != "second" {
		t.Fatalf("MCP servers %q, after the resume %q, next turn %q; want first, first, second", first, resumed, q.st.MCP[0].Name)
	}
}

// TestAdvance_aSessionGoesOnFromItsStateAsJSON: a session suspended while
// its turn waits on a job goes on from its state as its log holds it:
// the job's end runs the call that waits on it.
func TestAdvance_aSessionGoesOnFromItsStateAsJSON(t *testing.T) {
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
	q := drive(&st, jobDone("j1", "built", false)).to(reqTools)

	// Assert
	if q.last.Calls[0].In.JobEnd.Output != "built" {
		t.Fatalf("the session went on with %+v; want the call run with its job's end", q.last)
	}
}

// TestStatus_namesTheSessionsSpecialistAndHowItsTurnEnded: a session's
// status names its specialist and its turn's state, and a turn's outcome
// how it ended.
func TestStatus_namesTheSessionsSpecialistAndHowItsTurnEnded(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		state   sessionState
		status  Status
		outcome string
	}{
		"a parked specialist": {
			sessionState{SessionID: "s", Identity: Identity{Specialist: "r", Parent: "p"}, Phase: phaseParked},
			Status{ID: "s", Parent: "p", Specialist: "r", State: Running, Waiting: true},
			telemetry.OutcomeYield,
		},
		"a job that failed": {
			sessionState{SessionID: "s", Identity: Identity{Specialist: "ci"}, Terminal: Failed, Err: errors.New("broke")},
			Status{ID: "s", Specialist: "ci", State: Failed},
			telemetry.OutcomeError,
		},
		"a cancelled turn": {
			sessionState{SessionID: "s", Terminal: Failed, Err: context.Canceled},
			Status{ID: "s", State: Failed},
			telemetry.OutcomeCancelled,
		},
		"a closed session": {
			sessionState{SessionID: "s", Phase: phaseClosed, Result: "r"},
			Status{ID: "s", State: Complete, Result: "r"},
			telemetry.OutcomeOK,
		},
	} {
		if status, outcome := tc.state.status(), tc.state.outcome(); status != tc.status || outcome != tc.outcome {
			t.Errorf("%s: status %+v, outcome %q; want %+v, %q", name, status, outcome, tc.status, tc.outcome)
		}
	}
}
