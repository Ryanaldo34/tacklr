package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// phase is where a session is between its wakes.
type phase string

const (
	// phaseIdle is a session with no turn: it waits for a prompt.
	phaseIdle phase = ""
	// phaseRunning is a session whose turn runs. A run that starts in it
	// goes on with the turn a suspend stopped.
	phaseRunning phase = "running"
	// phaseParked is a session whose turn waits for an answer to a call.
	phaseParked phase = "parked"
	// phaseClosed is a session that was closed: it takes no more turns.
	phaseClosed phase = "closed"
)

// requestKind is the kind of step a session asks for next.
type requestKind string

const (
	// reqTake takes wakes from the mailbox, in Seq order: between turns
	// the oldest one; while a turn runs every one up to its first cancel
	// (see more). With Block, a run that finds none suspends.
	reqTake requestKind = "take"
	// reqCommit commits a round or prompts into the window.
	reqCommit requestKind = "commit"
	// reqInfer asks the model for a reply.
	reqInfer requestKind = "infer"
	// reqTools runs calls: their outcomes are the result.
	reqTools requestKind = "tools"
)

// request is the step a session asks for, whose result is its next input.
type request struct {
	Kind   requestKind     `json:"kind"`
	Block  bool            `json:"block,omitempty"`
	Commit tacklr.CommitIn `json:"commit,omitzero"`
	Calls  []tacklr.CallIn `json:"calls,omitempty"`
}

// effect is a write a step asks of the agent's brain: a record to keep,
// or, after a close, forgetting the messages the session saved. The
// runner carries a step's effects out once its entry is logged, and again
// after a crash until the next entry: each is idempotent.
type effect struct {
	Keep   *tacklr.Keep `json:"keep,omitempty"`
	Forget bool         `json:"forget,omitempty"`
}

// output is what a step does, in order: an event it emits, the start or
// end of its turn's span with its outcome, or a write to other sessions
// that goes in its entry's append: start a job, cancel one, tell the
// parent how the session ended, or close the session's children.
type output struct {
	Emit     *session.Event
	Begin    *starting
	EndTurn  string
	Err      *session.Failure
	Start    *tacklr.JobStart
	Cancel   session.ID
	Deliver  *tacklr.JobEnd
	Children bool
}

// input is the result of the step a session asked for: the wakes a take
// took, through the Seq of the last, or a step's result and error. A
// Tools step's calls are those that ran; Err is why the others did not.
type input struct {
	Wakes   []Wake
	Through session.Seq
	Round   *tacklr.Round
	Calls   []ran
	Err     error
}

// ran is one call of a Tools step that ran: its input and its outcome.
type ran struct {
	In  tacklr.CallIn  `json:"in"`
	Out tacklr.CallOut `json:"out"`
}

// commitFor is what a commit the session waits on was for.
type commitFor string

const (
	commitFirst commitFor = "first"
	commitRound commitFor = "round"
	commitInbox commitFor = "inbox"
)

// starting is a turn that starts: a prompt's (a job's task is its
// prompt), a resume's, or the running turn a run goes on with
// (turnContinue). Link is the request that resumed it, or the span of the
// run that stopped.
type starting struct {
	Kind   string
	User   *message.Message
	Resume map[string][]byte
	Auth   session.AuthContext
	State  map[string]any
	Link   telemetry.Carrier
}

// turnContinue is the kind of the span of a running turn that a new run
// goes on with.
const turnContinue = "continue"

// sessionState is a session as data: its phase, the open round, the inbox,
// its jobs, how its last turn ended, the step it waits on and the brain
// writes of the last. advance takes each step's result and gives the next step;
// it does no I/O. Every step's entry in the log holds the state after it
// (the engine row), so a run starts from the state at the log's tail, and
// a fork from the state at any entry.
type sessionState struct {
	SessionID session.ID
	Identity
	Phase phase `json:",omitempty"`

	Inbox []*message.Message
	// HostState is host values not yet committed. The next commit writes
	// them into the session's user state.
	HostState map[string]any
	// Round is the open round: each call's last outcome.
	Round *tacklr.Round
	// Finished says the model ended the running turn, which waits on its
	// jobs.
	Finished bool

	// Result is how the last turn ended: its answer, or its failure's
	// text.
	Result   string
	Terminal State
	Err      *session.Failure `json:",omitempty"`
	// Jobs are the session's running jobs, in start order: the one record
	// of their lifecycle.
	Jobs []jobRef
	// Trace is the trace of the turn that runs or is parked: the context
	// of the request that sent its prompt.
	Trace telemetry.Carrier
	// Span is the context of the turn's running span: each step and each
	// job the turn starts runs in it.
	Span telemetry.Carrier

	// Next is the step the session waits on.
	Next request
	// For is what the commit it waits on is for.
	For commitFor `json:",omitempty"`
	// Resume is the answers the running turn has yet to give its calls.
	Resume map[string][]byte `json:",omitempty"`
	// Held are the resumes and the close the session took while its turn
	// ran: it applies them, in order, once the turn ends or parks.
	Held []Wake `json:",omitempty"`
	// TakenThrough is the Seq of the last wake the session took: its
	// mailbox is the wakes after it.
	TakenThrough session.Seq `json:",omitempty"`
	// Ended says the session ended: it takes no wake but a close.
	Ended bool `json:",omitempty"`
	// Pending are the brain writes of the last step, for the runner.
	Pending []effect `json:",omitempty"`

	outs []output
}

// newState is the state of a new session: its identity, and the host
// state it was created with. It waits for a wake.
func newState(id session.ID, ident Identity, hostState map[string]any) *sessionState {
	return &sessionState{SessionID: id, Identity: ident, HostState: maps.Clone(hostState), Next: request{Kind: reqTake, Block: true}}
}

// jobRef is one job the session runs.
type jobRef struct {
	ID   session.ID
	Name string
}

// status is the session's status as the state holds it.
func (t *sessionState) status() Status {
	st := Status{
		ID:         t.SessionID,
		Parent:     t.Parent,
		Specialist: t.Specialist,
		State:      Running,
		Waiting:    t.Phase == phaseParked,
		Result:     t.Result,
	}
	switch {
	case t.Terminal != "":
		st.State = t.Terminal
	case t.Phase == phaseClosed:
		st.State = Complete
	}
	return st
}

// outcome is how the last turn ended, for its span: parked, cancelled,
// failed, or ok.
func (t *sessionState) outcome() string {
	switch {
	case t.Phase == phaseParked:
		return telemetry.OutcomeYield
	case t.Err != nil && t.Err.Kind == session.FailCancelled:
		return telemetry.OutcomeCancelled
	case t.Terminal == Failed:
		return telemetry.OutcomeError
	}
	return telemetry.OutcomeOK
}

// jobEnd is how the task session tells its parent it ended: its result,
// or why it failed.
func (t *sessionState) jobEnd() tacklr.JobEnd {
	return tacklr.JobEnd{Job: tacklr.Job{ID: string(t.SessionID), Name: t.Specialist}, Output: t.Result, Failed: t.Terminal == Failed}
}

// advance takes the result of the step the session waits on, asks for
// the next (Next), and gives what the runner does with the step, in
// order. The brain writes it asks for are added to Pending.
func (t *sessionState) advance(in input) []output {
	t.outs = nil
	t.Next = t.step(in)
	return t.outs
}

func (t *sessionState) step(in input) request {
	switch t.Next.Kind {
	case reqCommit:
		return t.committed(in.Err)
	case reqInfer:
		if in.Err != nil {
			return t.failed(in.Err)
		}
		t.Round = in.Round
		return t.loop()
	case reqTools:
		t.record(in.Calls)
		if in.Err != nil {
			return t.failed(in.Err)
		}
		return t.loop()
	}
	t.TakenThrough = max(t.TakenThrough, in.Through)
	if t.Phase != phaseRunning {
		return t.apply(in.Wakes[0])
	}
	cancelled := false
	for _, w := range in.Wakes {
		switch w.Kind {
		case WakeResume, WakeClose:
			t.Held = append(t.Held, w)
		default:
			cancelled = cancelled || w.Kind == WakeCancel
			t.apply(w)
		}
	}
	switch {
	case cancelled:
		return t.fail(failure(context.Canceled))
	case t.Round != nil:
		return t.loop()
	}
	return t.check()
}

// more reports whether the session takes another wake after w: a running
// turn takes every wake up to its first cancel, and holds a resume and a
// close until it ends or parks; between turns the session takes one at a
// time.
func (t *sessionState) more(w Wake) bool {
	return t.Phase == phaseRunning && w.Kind != WakeCancel
}

// between is the session between its turns: it applies the wakes it
// held while its turn ran; it ends once it is closed, or once its task's
// turn ended and is not parked, stopping its jobs, and an ended task
// session tells its parent how it ended. Else it waits for a wake.
func (t *sessionState) between() request {
	if len(t.Held) > 0 {
		w := t.Held[0]
		t.Held = t.Held[1:]
		return t.apply(w)
	}
	if !t.Ended && (t.Phase == phaseClosed || t.Task && t.Terminal != "" && t.Phase != phaseParked) {
		t.cancelJobs()
		t.Ended = true
		if t.Task {
			end := t.jobEnd()
			t.outs = append(t.outs, output{Deliver: &end})
		}
	}
	return request{Kind: reqTake, Block: true}
}

// apply is what a wake does, by the session's phase: the one place that
// decides it.
//
//   - A job's end is its waiting call's result or, for a background job,
//     an inbox message.
//   - A cancel stops the session's jobs; it fails a parked turn, and the
//     running turn once the wakes taken with it are applied.
//   - A prompt steers a running or parked turn; otherwise it starts a turn.
//   - A resume runs the turn with its answers; a close closes the session
//     and cleans up after it. A running turn holds both until it ends or
//     parks.
//   - An ended session takes only a close, and a closed one nothing.
func (t *sessionState) apply(w Wake) request {
	if t.Phase == phaseClosed || t.Ended && w.Kind != WakeClose {
		return t.between()
	}
	switch w.Kind {
	case WakeJob:
		t.jobEnded(w.Job)
	case WakeCancel:
		switch t.Phase {
		case phaseRunning:
			return request{}
		case phaseParked:
			return t.fail(failure(context.Canceled))
		}
		t.cancel()
	case WakePrompt:
		if t.Phase != phaseIdle {
			t.steer(w.Prompt)
			break
		}
		t.Trace = w.Trace
		return t.begin(starting{Kind: WakePrompt, User: userMessage(w.Prompt), Auth: w.Prompt.Auth, State: w.Prompt.State})
	case WakeResume:
		return t.begin(starting{Kind: WakeResume, Resume: w.Resume.Responses, Auth: w.Resume.Auth, State: w.Resume.State, Link: w.Trace})
	case WakeClose:
		t.Phase = phaseClosed
		t.cancelJobs()
		t.outs = append(t.outs, output{Children: true})
		t.Pending = append(t.Pending, effect{Forget: true})
	}
	if t.Phase == phaseRunning {
		return request{}
	}
	return t.between()
}

// begin starts the turn s: its span begins, and it commits what it
// brings and runs the turn's loop.
func (t *sessionState) begin(s starting) request {
	t.outs = append(t.outs, output{Begin: &s})
	t.queueState(s.State)
	t.Mounts = s.Auth.Apply(t.Mounts)
	t.Terminal, t.Err, t.Result, t.Finished = "", nil, "", false
	t.Phase, t.Resume = phaseRunning, s.Resume
	var first tacklr.CommitIn
	if s.User != nil {
		first.Users = []*message.Message{s.User}
		first.Round, t.Round = t.Round, nil
	}
	if first.Round != nil || first.Users != nil || t.HostState != nil {
		return t.commit(first, commitFirst)
	}
	return t.loop()
}

// loop is the turn's loop: run the open round's calls, wait on their jobs,
// park on a call, commit the round, and once no round is open take the
// wakes queued (waiting for one while the finished turn waits on its
// jobs) and check how the turn goes on.
func (t *sessionState) loop() request {
	rd := t.Round
	runs, err := rd.Next(t.Resume)
	t.Resume = nil
	switch {
	case err != nil:
		return t.fail(failure(err))
	case rd == nil:
		return request{Kind: reqTake, Block: t.Finished && len(t.Jobs) > 0}
	case rd.Complete():
		return t.commit(tacklr.CommitIn{Round: rd}, commitRound)
	case len(runs) == 0 && rd.Waits():
		return request{Kind: reqTake, Block: true}
	case len(runs) == 0:
		t.Phase = phaseParked
		park := rd.Calls[rd.Parked()].Out.Park
		t.emit(session.Event{Type: session.EventInterrupt, MessageID: park.InterruptID, Data: park.Data})
		return t.endTurn()
	}
	for i := range runs {
		runs[i].Running = t.jobs()
	}
	return request{Kind: reqTools, Calls: runs}
}

// check is how the turn goes on once no round is open: it commits the
// inbox, ends once the model finished and no job runs, waits on the jobs
// that do, or asks the model for its next reply.
func (t *sessionState) check() request {
	switch {
	case len(t.Inbox) > 0:
		users := t.Inbox
		t.Inbox = nil
		return t.commit(tacklr.CommitIn{Users: users}, commitInbox)
	case t.Finished && len(t.Jobs) == 0:
		t.Terminal = Complete
		t.emit(session.Event{Type: session.EventComplete})
		return t.endTurn()
	case t.Finished:
		return t.loop()
	}
	return request{Kind: reqInfer}
}

// commit asks to commit in, with the host values not committed yet.
func (t *sessionState) commit(in tacklr.CommitIn, why commitFor) request {
	in.State, t.For = t.HostState, why
	return request{Kind: reqCommit, Commit: in}
}

// committed goes on after a commit, or fails the turn with its error.
func (t *sessionState) committed(err error) request {
	if err != nil {
		return t.fail(failure(err))
	}
	t.HostState = nil
	switch t.For {
	case commitRound:
		rd := t.Round
		if t.Round = nil; len(rd.Calls) == 0 {
			t.Result, t.Finished = rd.Result, true
		}
	case commitInbox:
		t.Finished = false
		return t.check()
	}
	return t.loop()
}

// failed fails the turn with the error a step ended with. A step a cancel
// stopped ends with context.Canceled: the turn takes its wakes, and the
// cancel among them fails it.
func (t *sessionState) failed(err error) request {
	if errors.Is(err, context.Canceled) {
		return request{Kind: reqTake}
	}
	return t.fail(failure(err))
}

// fail ends the turn with f, which is its result. A cancel also cancels
// what the turn queued.
func (t *sessionState) fail(f *session.Failure) request {
	t.Err, t.Result, t.Terminal = f, f.Text, Failed
	if f.Kind == session.FailCancelled {
		t.cancel()
	}
	t.emit(session.Event{Type: session.EventError, Content: f.Text, Failure: f})
	return t.endTurn()
}

// failure is err as the failure a turn ends with: its text, and the kind
// of stop a client acts on.
func failure(err error) *session.Failure {
	f := &session.Failure{Text: err.Error()}
	switch {
	case errors.Is(err, context.Canceled):
		f.Text, f.Kind = context.Canceled.Error(), session.FailCancelled
	case errors.Is(err, tacklr.ErrContextLength):
		f.Kind = session.FailContextLength
	case errors.Is(err, tacklr.ErrMaxTokens):
		f.Kind = session.FailMaxTokens
	case errors.Is(err, tacklr.ErrModelRefused):
		f.Kind = session.FailRefused
	}
	return f
}

// cancel stops the session's jobs and drops what it queued for its turn:
// the inbox and the host state.
func (t *sessionState) cancel() {
	t.cancelJobs()
	t.Inbox, t.HostState = nil, nil
}

// endTurn ends the turn's span and goes on between turns.
func (t *sessionState) endTurn() request {
	if t.Terminal != "" {
		t.Phase = phaseIdle
	}
	t.outs = append(t.outs, output{EndTurn: t.outcome(), Err: t.Err})
	return t.between()
}

func (t *sessionState) emit(ev session.Event) {
	t.outs = append(t.outs, output{Emit: &ev})
}

// record puts each call that ran back on the open round, and starts and
// cancels the jobs each one asks for.
func (t *sessionState) record(calls []ran) {
	for _, c := range calls {
		t.Round.Record(c.In, c.Out)
		for _, id := range c.Out.Cancels {
			if k := slices.IndexFunc(t.Jobs, func(j jobRef) bool { return j.ID == session.ID(id) }); k >= 0 {
				t.outs = append(t.outs, output{Cancel: t.Jobs[k].ID})
				t.Jobs = slices.Delete(t.Jobs, k, k+1)
			}
		}
		for _, s := range c.Out.Starts {
			t.Jobs = append(t.Jobs, jobRef{ID: session.ID(s.ID), Name: s.Name})
			t.outs = append(t.outs, output{Start: &s})
		}
	}
}

// jobEnded records end: the result of the call that waits on the job, or
// else an inbox message. A job the session no longer runs is dropped.
func (t *sessionState) jobEnded(end tacklr.JobEnd) {
	i := slices.IndexFunc(t.Jobs, func(j jobRef) bool { return string(j.ID) == end.ID })
	if i < 0 {
		return
	}
	t.Jobs = slices.Delete(t.Jobs, i, i+1)
	if t.Round.Deliver(end) {
		return
	}
	verb := "completed"
	if end.Failed {
		verb = "failed"
	}
	t.Inbox = append(t.Inbox, &message.Message{Role: message.RoleUser, Content: fmt.Sprintf("Job %s (%s) %s:\n%s", end.ID, end.Name, verb, end.Output)})
}

// cancelJobs stops every job the session runs and forgets them.
func (t *sessionState) cancelJobs() {
	for _, j := range t.Jobs {
		t.outs = append(t.outs, output{Cancel: j.ID})
	}
	t.Jobs = nil
}

// jobs are the running jobs, in start order.
func (t *sessionState) jobs() []tacklr.Job {
	out := make([]tacklr.Job, len(t.Jobs))
	for i, j := range t.Jobs {
		out[i] = tacklr.Job{ID: string(j.ID), Name: j.Name}
	}
	return out
}

// steer queues a prompt onto the turn, with its mounts and state.
func (t *sessionState) steer(p Prompt) {
	t.Inbox = append(t.Inbox, userMessage(p))
	t.Mounts = p.Auth.Apply(t.Mounts)
	t.queueState(p.State)
}

// queueState adds host values for the next commit; a later value for a
// key wins.
func (t *sessionState) queueState(hostState map[string]any) {
	if len(hostState) == 0 {
		return
	}
	if t.HostState == nil {
		t.HostState = make(map[string]any, len(hostState))
	}
	maps.Copy(t.HostState, hostState)
}

// userMessage is the prompt's text, or the host's own user message.
func userMessage(p Prompt) *message.Message {
	if p.UserMessage != nil {
		return p.UserMessage
	}
	return &message.Message{Role: message.RoleUser, Content: p.Text}
}
