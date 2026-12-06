package engine

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// probe is a session's state, its mailbox, every step it asked for, and
// what the runner would do for it.
type probe struct {
	st        *sessionState
	mail      []queued
	reqs      []string
	events    []session.Event
	cancels   []session.ID
	delivered []tacklr.JobEnd
	closes    int
	spans     []string
	commits   []tacklr.CommitIn
	last      request
}

// drive posts mail to st, which waits on the step it asks for.
func drive(st *sessionState, mail ...wake) *probe {
	p := (&probe{st: st}).post(mail...)
	p.ask()
	return p
}

// post logs ws in the session's mailbox.
func (p *probe) post(ws ...wake) *probe {
	for _, w := range ws {
		p.mail = append(p.mail, queued{Seq: p.st.TakenThrough + session.Seq(len(p.mail)) + 1, Wake: w})
	}
	return p
}

// ask records the step the session asks for.
func (p *probe) ask() {
	r := p.st.Next
	kind := string(r.Kind)
	if r.Block {
		kind += "!"
	}
	if r.Kind == reqCommit {
		p.commits = append(p.commits, r.Commit)
	}
	p.reqs, p.last = append(p.reqs, kind), r
}

// suspended reports whether the session waits on an empty mailbox.
func (p *probe) suspended() bool {
	return p.last.Kind == reqTake && p.last.Block && len(p.mail) == 0
}

// feed advances the session with each input in turn, and records what it
// does. A take gets the mailbox, as the runtime gives it; a suspended
// session is not fed.
func (p *probe) feed(ins ...input) *probe {
	for _, in := range ins {
		if p.suspended() {
			continue
		}
		if p.last.Kind == reqTake {
			in.Mail = p.mail
		}
		for _, out := range p.st.advance(in) {
			switch {
			case out.Emit != nil:
				p.events = append(p.events, *out.Emit)
			case out.EndTurn != "":
				p.spans = append(p.spans, out.EndTurn)
			case out.Cancel != nil:
				p.cancels = append(p.cancels, out.Cancel.ID)
			case out.Deliver != nil:
				p.delivered = append(p.delivered, *out.Deliver)
			case out.Children != nil && out.Children.Kind == wakeClose:
				p.closes++
			}
		}
		p.mail = slices.DeleteFunc(p.mail, func(q queued) bool { return q.Seq <= p.st.TakenThrough })
		p.st.Writes = nil
		p.ask()
	}
	return p
}

// to feeds empty results (a commit that succeeded, the mailbox) until the
// session asks for a step of kind.
func (p *probe) to(kind requestKind) *probe {
	for range 20 {
		if p.last.Kind == kind {
			return p
		}
		if p.suspended() {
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
		if p.suspended() {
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

func woke(kind wakeKind) wake { return wake{Kind: kind} }

func said(text string) wake {
	return wake{Kind: wakePrompt, Prompt: Prompt{UserMessage: &message.Message{Role: message.RoleUser, Content: text}}}
}

// answered is the user's answer text to the question of call id.
func answered(id, text string) wake {
	return wake{Kind: wakeResume, Resume: Resume{CallID: id, Answer: session.Answer{Text: text}}}
}

func jobDone(job, out string, failed bool) wake {
	return wake{Kind: wakeJob, Job: tacklr.JobEnd{Job: tacklr.Job{ID: job, Name: "ci"}, Output: out, Failed: failed}}
}

func text(answer string) input { return input{Round: &tacklr.Round{Result: answer}} }

func reply(ids ...string) input {
	r := &tacklr.Round{}
	for _, id := range ids {
		r.Calls = append(r.Calls, call(id))
	}
	return input{Round: r}
}

func outcomes(calls ...tacklr.Call) input { return input{Calls: calls} }

func call(id string) tacklr.Call {
	return tacklr.Call{In: tacklr.CallIn{Tool: message.ToolCall{ID: id, Name: id}}}
}

func done(id string) tacklr.Call {
	return tacklr.Call{In: call(id).In, Out: tacklr.CallOut{Result: &message.Message{Role: message.RoleTool, ToolCallID: id}}}
}

// parked is call id asking its user a question.
func parked(id string) tacklr.Call {
	return tacklr.Call{In: call(id).In, Out: tacklr.CallOut{Ask: &session.Ask{CallID: id, Question: &session.QuestionAsk{Text: "?"}}}}
}

func awaiting(id, job string) tacklr.Call {
	return tacklr.Call{In: call(id).In, Out: tacklr.CallOut{Await: job, Starts: []tacklr.JobStart{{ID: job, Name: "ci"}}}}
}

func startsJob(id, job string) tacklr.Call {
	c := done(id)
	c.Out.Starts = []tacklr.JobStart{{ID: job, Name: "ci"}}
	return c
}

func fresh() *sessionState { return newState("s", identity{}, nil) }

// failText is the text of ev's failure, or empty.
func failText(ev session.Event) string {
	if ev.Failure == nil {
		return ""
	}
	return ev.Failure.Text
}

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

// TestAdvance_aParkedTurnWaitsAndGoesOnWithItsAnswer: a turn whose call
// asks its user raises the ask and parks; a prompt meanwhile steers it,
// the answer runs the call, and the steer is committed before the model's
// next request.
func TestAdvance_aParkedTurnWaitsAndGoesOnWithItsAnswer(t *testing.T) {
	t.Parallel()
	// Arrange
	p := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1", "c2"), outcomes(parked("c1"), done("c2")))
	ask, waiting := p.end(), p.st.status()

	// Act
	p.post(said("steer"), answered("c1", "yes")).to(reqTools)
	answer := p.last.Calls[0].Answer
	p.feed(outcomes(done("c1"))).to(reqInfer)

	// Assert
	if ask.Type != session.EventAsk || ask.Ask.CallID != "c1" || len(waiting.Asks) != 1 || waiting.Asks[0].CallID != "c1" || p.spans[0] != telemetry.OutcomeParked {
		t.Fatalf("ask %+v, status %+v, spans %v; want the turn parked on c1", ask, waiting, p.spans)
	}
	last := p.commits[len(p.commits)-1]
	if answer.Text != "yes" || len(last.Users) != 1 || last.Users[0].Content != "steer" {
		t.Fatalf("the call tacklr.Call with %+v, the last commit %+v; want the answer, then the steer", answer, last)
	}
}

// TestAdvance_theAsksOfAReplyAreRaisedAtOnceAndAnsweredInAnyOrder: every
// call of a reply that asks raises its ask at once; an answer runs only
// the call it answers, and the round commits once each call has its
// result.
func TestAdvance_theAsksOfAReplyAreRaisedAtOnceAndAnsweredInAnyOrder(t *testing.T) {
	t.Parallel()
	// Act
	p := drive(fresh(), said("go")).to(reqInfer).feed(reply("g1", "g2"), outcomes(parked("g1"), parked("g2")))
	raised := len(p.events)
	p.post(answered("g2", "y")).to(reqTools)
	first := p.last.Calls
	p.feed(outcomes(done("g2"))).post(answered("g1", "y")).to(reqTools)
	second := p.last.Calls
	p.feed(outcomes(done("g1"))).to(reqInfer)

	// Assert
	var asks []string
	for _, ev := range p.events[:raised] {
		if ev.Type == session.EventAsk {
			asks = append(asks, ev.Ask.CallID)
		}
	}
	if !slices.Equal(asks, []string{"g1", "g2"}) || len(first) != 1 || first[0].Tool.ID != "g2" || len(second) != 1 || second[0].Tool.ID != "g1" {
		t.Fatalf("asks %v, runs %v then %v; want both asks raised, then each call run alone once answered", asks, first, second)
	}
}

// TestAdvance_anAnswerWhileTheTurnRunsRunsItsCall: an answer that comes
// while the turn runs, waiting on another call's job, runs the call it
// answers at once.
func TestAdvance_anAnswerWhileTheTurnRunsRunsItsCall(t *testing.T) {
	t.Parallel()
	// Act
	p := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1", "c2"), outcomes(parked("c1"), awaiting("c2", "j1"))).post(answered("c1", "early")).to(reqTools)

	// Assert
	if len(p.last.Calls) != 1 || p.last.Calls[0].Answer.Text != "early" {
		t.Fatalf("tacklr.Call %+v; want c1 run with its answer", p.last.Calls)
	}
}

// TestAdvance_aResumeWithoutAnAnswerBringsItsCredentials: a resume that
// answers no ask applies its credentials and state to the session in any
// phase, and runs no turn.
func TestAdvance_aResumeWithoutAnAnswerBringsItsCredentials(t *testing.T) {
	t.Parallel()
	auth := wake{Kind: wakeResume, Resume: Resume{Auth: session.AuthContext{Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive"}}}}, State: map[string]any{"k": "v"}}}

	// Act
	idle := drive(fresh(), auth).settle()
	parkedTurn := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1"), outcomes(parked("c1"))).post(auth).settle()

	// Assert
	for name, p := range map[string]*probe{"idle": idle, "parked": parkedTurn} {
		if len(p.st.Mounts) != 1 || p.st.Mounts[0].Alias != "drive" || p.st.HostState["k"] != "v" || p.last.Kind != reqTake {
			t.Errorf("%s: mounts %+v, state %v, then %s; want the drive mounted, the state queued and a wait", name, p.st.Mounts, p.st.HostState, p.last.Kind)
		}
	}
}

// TestAdvance_aCancelFailsTheTurnWhereverItIs: a cancel fails the turn as
// cancelled while its model answers, while a tool runs, while a call waits
// on its job, while the finished turn waits on its background job, and
// while it is parked, and stops the session's jobs. The prompts queued
// before it go with the turn; one after it is the next turn's. Each
// cancel is an event of the session.
func TestAdvance_aCancelFailsTheTurnWhereverItIs(t *testing.T) {
	t.Parallel()
	cancel := woke(wakeCancel)
	asking := func() *probe { return drive(fresh(), said("go")).to(reqInfer) }
	for name, tc := range map[string]struct {
		p    *probe
		jobs []session.ID
	}{
		"its model request": {asking().post(cancel).feed(input{Err: context.Canceled}).settle(), nil},
		"a tool":            {asking().post(cancel).feed(reply("c1"), input{Err: context.Canceled}).settle(), nil},
		"a call waiting on its job": {
			asking().feed(reply("c1"), outcomes(awaiting("c1", "j1"))).post(cancel).feed(input{}), []session.ID{"j1"},
		},
		"a finished turn waiting on its job": {
			asking().feed(reply("c1"), outcomes(startsJob("c1", "j1"))).to(reqInfer).feed(text("waiting")).to(reqTake).feed(input{}).post(cancel).feed(input{}),
			[]session.ID{"j1"},
		},
		"a parked turn": {asking().feed(reply("c1"), outcomes(parked("c1"))).post(cancel).feed(input{}), nil},
	} {
		if end := tc.p.end(); end.Failure == nil || end.Failure.Kind != session.FailCancelled || !slices.Equal(tc.p.cancels, tc.jobs) || len(tc.p.st.Jobs) != 0 {
			t.Errorf("%s: end %+v, jobs stopped %v; want the turn cancelled and %v stopped", name, end, tc.p.cancels, tc.jobs)
		}
	}
	next := asking().post(said("steer"), cancel, said("next")).feed(input{Err: context.Canceled}).to(reqCommit)
	if users := next.last.Commit.Users; len(users) != 1 || users[0].Content != "next" {
		t.Fatalf("the turn after the cancel committed %+v; want only the prompt sent after it", users)
	}
	idle := drive(fresh(), cancel).feed(input{})
	if len(idle.events) != 1 || idle.events[0].Type != session.EventCancelled || idle.last.Kind != reqTake {
		t.Fatalf("an idle cancel made %+v, then %s; want it cancelled, then a wait", idle.events, idle.last.Kind)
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
	p := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1"), outcomes(awaiting("c1", "j1"))).post(jobDone("j1", "built", false)).to(reqTools)
	waited := p.last.Calls[0].JobEnd
	p.feed(outcomes(startsJob("c1", "j2"))).to(reqInfer).feed(text("waiting")).to(reqTake).feed(input{})
	waiting := p.last
	p.post(jobDone("gone", "late", false)).feed(input{})
	dropped := p.last
	p.post(said("meanwhile"), jobDone("j2", "broke", true)).to(reqCommit)
	inbox := p.last.Commit.Users

	parkedJob := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1", "c2"), outcomes(parked("c1"), startsJob("c2", "j4"))).post(jobDone("j4", "out", false)).feed(input{})

	stop := done("c2")
	stop.Out.Cancels = []string{"j3"}
	q := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1"), outcomes(startsJob("c1", "j3"))).to(reqInfer).feed(reply("c2"), outcomes(stop)).to(reqInfer).feed(text("done")).settle()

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

// TestAdvance_aCloseEndsTheSessionOnceItsTurnDidAndClosesItsChildren: a
// close while the turn runs waits for it to end; a close while parked
// stops the parked turn's jobs. Either way the session ends and closes its
// children.
func TestAdvance_aCloseEndsTheSessionOnceItsTurnDidAndClosesItsChildren(t *testing.T) {
	t.Parallel()
	// Act
	running := drive(fresh(), said("go")).to(reqInfer).post(woke(wakeClose)).feed(text("hi")).settle()
	parkedTurn := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1", "c2"), outcomes(parked("c1"), startsJob("c2", "j1"))).post(woke(wakeClose)).settle()

	// Assert
	if !slices.ContainsFunc(running.events, func(ev session.Event) bool { return ev.Type == session.EventComplete }) || running.end().Type != session.EventEnded || running.closes != 1 || !running.st.Ended {
		t.Fatalf("closed while running: end %+v, %d child closes; want the turn ended, then its children closed", running.end(), running.closes)
	}
	if parkedTurn.closes != 1 || !slices.Equal(parkedTurn.cancels, []session.ID{"j1"}) || parkedTurn.st.status().State != Complete {
		t.Fatalf("closed while parked: %d child closes, stopped %v; want its children closed, its job stopped, and the session complete", parkedTurn.closes, parkedTurn.cancels)
	}
}

// TestAdvance_aTaskSessionEndsWithItsTurnAndTellsItsParent: a task
// session ends with its turn and tells its parent its answer or failure.
// A close after the end closes its children.
func TestAdvance_aTaskSessionEndsWithItsTurnAndTellsItsParent(t *testing.T) {
	t.Parallel()
	task := func() *probe {
		return drive(newState("s", identity{Specialist: "ci", Parent: "p", Task: true}, nil), said("go")).to(reqInfer)
	}
	answered := task().feed(text("done")).settle()
	broke := task().feed(input{Err: errors.New("broke")}).settle()
	answered.post(woke(wakeClose)).settle()

	for name, tc := range map[string]struct {
		p      *probe
		output string
		failed bool
	}{
		"an answer": {answered, "done", false},
		"a failure": {broke, "broke", true},
	} {
		if len(tc.p.delivered) != 1 {
			t.Fatalf("%s: delivered %+v; want one end", name, tc.p.delivered)
		}
		if got := tc.p.delivered[0]; got.ID != "s" || got.Name != "ci" || got.Output != tc.output || got.Failed != tc.failed {
			t.Errorf("%s: delivered %+v; want %q, failed %v", name, got, tc.output, tc.failed)
		}
	}
	if answered.closes != 1 {
		t.Fatalf("closed children %d times; want once, on the close", answered.closes)
	}
}

// TestAdvance_aCommitThatFailsFailsTheTurn: a commit the harness refuses
// fails the turn with its error, which is the session's result.
func TestAdvance_aCommitThatFailsFailsTheTurn(t *testing.T) {
	t.Parallel()
	// Act
	p := drive(fresh(), said("go")).to(reqCommit).feed(input{Err: errors.New("unsupported content")})

	// Assert
	if end := p.end(); end.Type != session.EventError || failText(end) != "unsupported content" || p.st.status().Result != "unsupported content" || p.last.Kind != reqTake {
		t.Fatalf("end %+v, status %+v, then %s; want the turn failed with its result and the session waiting", end, p.st.status(), p.last.Kind)
	}
}

// TestAdvance_theHostsStateGoesWithItsTurn: a prompt's state goes in its
// turn's first commit, and a resume's in its own.
func TestAdvance_theHostsStateGoesWithItsTurn(t *testing.T) {
	t.Parallel()
	// Arrange
	stateful := said("go")
	stateful.Prompt.State = map[string]any{"k": "prompt"}
	resume := answered("c1", "y")
	resume.Resume.State = map[string]any{"k": "resume"}

	// Act
	p := drive(fresh(), stateful).to(reqCommit)
	promptState := p.last.Commit.State
	p.to(reqInfer).feed(reply("c1"), outcomes(parked("c1"))).post(resume).to(reqCommit)
	resumeState := p.last.Commit.State

	// Assert
	if promptState["k"] != "prompt" || resumeState["k"] != "resume" {
		t.Fatalf("states committed %v then %v; want the prompt's, then the resume's", promptState, resumeState)
	}
}

// TestAdvance_aSessionGoesOnFromItsStateAsJSON: a session suspended while
// its turn waits on a job goes on from its state as its log holds it:
// the job's end runs the call that waits on it.
func TestAdvance_aSessionGoesOnFromItsStateAsJSON(t *testing.T) {
	t.Parallel()
	// Arrange
	p := drive(fresh(), said("go")).to(reqInfer).feed(reply("c1"), outcomes(awaiting("c1", "j1")))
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
	if q.last.Calls[0].JobEnd.Output != "built" {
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
			sessionState{SessionID: "s", identity: identity{Specialist: "r", Parent: "p"}, Phase: phaseParked, Round: &tacklr.Round{Calls: []tacklr.Call{{In: parked("c1").In, Out: parked("c1").Out}}}},
			Status{ID: "s", Parent: "p", Specialist: "r", State: Running, Asks: []session.Ask{*parked("c1").Out.Ask}},
			telemetry.OutcomeParked,
		},
		"a job that failed": {
			sessionState{SessionID: "s", identity: identity{Specialist: "ci"}, Terminal: Failed, Err: &session.Failure{Text: "broke"}},
			Status{ID: "s", Specialist: "ci", State: Failed},
			telemetry.OutcomeError,
		},
		"a cancelled turn": {
			sessionState{SessionID: "s", Terminal: Failed, Err: &session.Failure{Text: "context canceled", Kind: session.FailCancelled}},
			Status{ID: "s", State: Failed},
			telemetry.OutcomeCancelled,
		},
		"a closed session": {
			sessionState{SessionID: "s", Phase: phaseClosed, Result: "r"},
			Status{ID: "s", State: Complete, Result: "r"},
			telemetry.OutcomeOK,
		},
	} {
		if status, outcome := tc.state.status(), tc.state.outcome(); !reflect.DeepEqual(status, tc.status) || outcome != tc.outcome {
			t.Errorf("%s: status %+v, outcome %q; want %+v, %q", name, status, outcome, tc.status, tc.outcome)
		}
	}
}
