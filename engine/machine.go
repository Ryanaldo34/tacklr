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
	// reqTake takes wakes from the mailbox: between turns the oldest one;
	// while a turn runs every one it applies to (see takes). With Block, a
	// run that finds none suspends.
	reqTake requestKind = "take"
	// reqBegin starts a turn's span: its context is the result.
	reqBegin requestKind = "begin"
	// reqCommit commits a round or prompts into the window.
	reqCommit requestKind = "commit"
	// reqInfer asks the model for a reply.
	reqInfer requestKind = "infer"
	// reqTools runs calls: their outcomes are the result.
	reqTools requestKind = "tools"
	// reqJob runs a worker session's job on its task.
	reqJob requestKind = "job"
	// reqEnd ends the session: it takes no more turns.
	reqEnd requestKind = "end"
	// reqDeliver tells the ended session's parent how it ended: Delivery.
	reqDeliver requestKind = "deliver"
	// reqClean cleans up after the ended session's close: its
	// credentials, its children, and the messages it saved.
	reqClean requestKind = "clean"
)

// request is the step a session asks for, whose result is its next input.
type request struct {
	Kind     requestKind
	Block    bool
	Turn     turnStart
	Commit   tacklr.CommitIn
	Calls    []tacklr.Call
	Job      string
	Task     string
	Delivery session.JobEnd
}

// effect is a step a session asks for that has no result: an event to
// emit, a job to start or cancel, or the end of the turn's span with its
// outcome.
type effect struct {
	Emit    *session.Event
	Start   *tacklr.JobStart
	Cancel  session.ID
	EndTurn string
	Err     error
}

// input is the result of the step a session asked for: Run, instead, says
// a run of the session starts.
type input struct {
	Run   bool
	Wakes []session.Wake
	Span  telemetry.Carrier
	Reply tacklr.Reply
	Calls []tacklr.Call
	Out   string
	Err   error
}

// commitFor is what a commit the session waits on was for.
type commitFor string

const (
	commitFirst commitFor = "first"
	commitRound commitFor = "round"
	commitInbox commitFor = "inbox"
)

// starting is a turn whose span the session waits on: a prompt's, a
// resume's, a worker's task, or the running turn a run goes on with.
type starting struct {
	Kind   string
	User   *message.Message    `json:",omitempty"`
	Resume map[string][]byte   `json:",omitempty"`
	Auth   session.AuthContext `json:",omitempty"`
	State  map[string]any      `json:",omitempty"`
	Task   string              `json:",omitempty"`
}

// sessionState is a session as data: its phase, the open round, the inbox,
// its jobs, how its last turn ended, and the step it waits on. advance
// takes each step's result and gives the next step; it does no I/O, so a
// session's whole course is a fold of its steps' results over it. It
// encodes as JSON in suspend entries, and a run starts from the last one.
type sessionState struct {
	SessionID session.ID
	session.Identity
	Phase phase `json:",omitempty"`

	MCP     []session.MCPServer
	Inbox   []*message.Message
	NextMCP []session.MCPServer
	// HostState is host values not yet committed. The next commit writes
	// them into the session's user state.
	HostState map[string]any
	// Round is the open round: each call's last outcome.
	Round *tacklr.Round
	// Finished says the model ended the running turn, which waits on its
	// jobs.
	Finished bool

	Result   string
	Terminal session.State
	Err      error `json:"-"`
	// Jobs are the session's running jobs, in start order: the one record
	// of their lifecycle.
	Jobs []jobRef
	// Trace is the trace of the turn that runs or is parked: the context
	// of the request that sent its prompt.
	Trace telemetry.Carrier
	// Span is the context of the turn's running span: each step and each
	// job the turn starts runs in it.
	Span telemetry.Carrier

	// Await is the step whose result the session waits on.
	Await requestKind `json:",omitempty"`
	// For is what the commit it waits on is for.
	For commitFor `json:",omitempty"`
	// Starting is the turn whose span it waits on.
	Starting *starting `json:",omitempty"`
	// Resume is the answers the running turn has yet to give its calls.
	Resume map[string][]byte `json:",omitempty"`
	// Ended says the session ended; Delivered, that its parent has its
	// end; Cleaned, that its close's cleanup ran.
	Ended     bool `json:",omitempty"`
	Delivered bool `json:",omitempty"`
	Cleaned   bool `json:",omitempty"`

	effects []effect
}

// newState is the state of a new session: its identity, and the MCP
// servers and host state it was created with.
func newState(id session.ID, ident session.Identity, mcp []session.MCPServer, hostState map[string]any) *sessionState {
	return &sessionState{SessionID: id, Identity: ident, MCP: mcp, HostState: maps.Clone(hostState)}
}

// turnStart is what a turn's span starts with: its kind (prompt, resume,
// or continue for a turn a suspend stopped), the prompt's length and the
// answers it resumes with, and its trace. Parent is the context of the
// turn's trace; Link is the request that resumed it.
type turnStart struct {
	Kind      string
	PromptLen int
	Resumes   int
	Parent    telemetry.Carrier
	Link      telemetry.Carrier
}

// jobRef is one job the session started, by a deterministic id. Call is
// the key of the call that waits on it; empty for a background job. A
// waited job's end is kept (Ended, Result) until its call takes it.
type jobRef struct {
	ID     session.ID
	Name   string
	Call   string `json:",omitempty"`
	Ended  bool   `json:",omitempty"`
	Result session.JobResult
}

// status is the session's status as the state holds it.
func (t *sessionState) status() session.Status {
	st := session.Status{
		ID:         t.SessionID,
		Parent:     t.Parent,
		Specialist: t.Specialist,
		State:      session.Running,
		Waiting:    t.Phase == phaseParked,
		Result:     t.Result,
	}
	if t.Worker != "" {
		st.Kind, st.Specialist = session.KindWorker, t.Worker
	} else if t.Specialist != "" {
		st.Kind = session.KindSpecialist
	}
	switch {
	case t.Terminal != "":
		st.State = t.Terminal
	case t.Phase == phaseClosed:
		st.State = session.Complete
	}
	return st
}

// outcome is how the last turn ended, for its span: parked, cancelled,
// failed, or ok.
func (t *sessionState) outcome() string {
	switch {
	case t.Phase == phaseParked:
		return telemetry.OutcomeYield
	case errors.Is(t.Err, context.Canceled):
		return telemetry.OutcomeCancelled
	case t.Terminal == session.Failed:
		return telemetry.OutcomeError
	}
	return telemetry.OutcomeOK
}

// jobEnd is how a task session tells its parent it ended: its result, or
// why it failed.
func jobEnd(id session.ID, result string, err error) session.JobEnd {
	if err != nil {
		return session.JobEnd{ID: id, Result: session.JobResult{Output: err.Error(), Failed: true}}
	}
	return session.JobEnd{ID: id, Result: session.JobResult{Output: result}}
}

// advance takes the result of the step the session waits on and gives the
// steps it asks for next: the effects to carry out in order, then the step
// whose result is its next input.
func (t *sessionState) advance(in input) ([]effect, request) {
	t.effects = nil
	req := t.step(in)
	return t.effects, req
}

func (t *sessionState) step(in input) request {
	switch {
	case in.Run && t.Phase == phaseRunning:
		return t.begin(turnStart{Kind: "continue", Parent: t.Trace}, starting{Kind: "continue"})
	case in.Run:
		return t.between()
	}
	switch t.Await {
	case reqBegin:
		t.Span = in.Span
		return t.started()
	case reqCommit:
		return t.committed(in.Err)
	case reqInfer:
		if in.Err != nil {
			return t.failed(in.Err)
		}
		t.Round = tacklr.NewRound(in.Reply)
		return t.loop()
	case reqTools:
		if err := t.record(in.Calls); err != nil {
			return t.failed(err)
		}
		return t.loop()
	case reqEnd, reqDeliver, reqClean:
		return t.between()
	case reqJob:
		if errors.Is(in.Err, context.Canceled) {
			return t.failed(in.Err)
		}
		return t.worked(in.Out, in.Err)
	}
	if t.Phase != phaseRunning {
		return t.apply(in.Wakes[0])
	}
	cancelled := false
	for _, w := range in.Wakes {
		cancelled = cancelled || w.Kind == session.WakeCancel
		t.apply(w)
	}
	switch {
	case cancelled:
		return t.fail(context.Canceled)
	case t.Round != nil:
		return t.loop()
	}
	return t.check()
}

// takes reports whether the session takes w from its mailbox now, and
// whether it takes more after it: between turns it takes the oldest wake;
// a running turn takes every wake up to its first cancel, and leaves a
// resume and a close there until it ends.
func (t *sessionState) takes(w session.Wake) (take, more bool) {
	switch {
	case t.Phase != phaseRunning:
		return true, false
	case w.Kind == session.WakeResume, w.Kind == session.WakeClose:
		return false, true
	}
	return true, w.Kind != session.WakeCancel
}

// between is the session between its turns: it ends once it is closed,
// or once its task's turn ended and is not parked, stopping its jobs; an
// ended session tells its parent how it ended, and cleans up after its
// close. Else it waits for a wake.
func (t *sessionState) between() request {
	switch {
	case !t.Ended && (t.Phase == phaseClosed || t.Task && t.Terminal != "" && t.Phase != phaseParked):
		t.cancelJobs()
		t.Ended = true
		return t.ask(request{Kind: reqEnd})
	case t.Ended && t.Parent != "" && !t.Delivered:
		t.Delivered = true
		end := jobEnd(t.SessionID, t.Result, nil)
		if t.Task && t.Terminal == session.Failed {
			end = jobEnd(t.SessionID, "", t.Err)
		}
		return t.ask(request{Kind: reqDeliver, Delivery: end})
	case t.Ended && t.Phase == phaseClosed && !t.Cleaned:
		t.Cleaned = true
		return t.ask(request{Kind: reqClean})
	}
	return t.ask(request{Kind: reqTake, Block: true})
}

// apply is what a wake does, by the session's phase: the one place that
// decides it.
//
//   - A job's end is its waiting call's result or, for a background job,
//     an inbox message.
//   - A cancel stops the session's jobs; it fails a parked turn, and the
//     running turn once the wakes taken with it are applied.
//   - A prompt steers a running or parked turn; otherwise it starts a turn
//     (a worker session runs its job).
//   - A resume runs the turn with its answers; a close closes the session.
//     Neither is taken while a turn runs.
//   - An ended session takes only a close.
func (t *sessionState) apply(w session.Wake) request {
	if t.Ended && w.Kind != session.WakeClose {
		return t.between()
	}
	switch w.Kind {
	case session.WakeJob:
		t.jobEnded(w.Job)
	case session.WakeCancel:
		if t.Phase == phaseRunning {
			return request{}
		}
		t.cancelJobs()
		t.Inbox, t.NextMCP = nil, nil
		if t.Phase == phaseParked {
			t.HostState = nil
			t.Phase, t.Terminal, t.Err = phaseIdle, session.Failed, context.Canceled
			t.emit(session.FailureEvent(context.Canceled))
		}
	case session.WakePrompt:
		user := userMessage(w.Prompt)
		switch {
		case t.Phase != phaseIdle:
			t.steer(w.Prompt)
		case t.Worker != "":
			t.Trace = w.Trace
			return t.begin(turnStart{Kind: session.WakePrompt, PromptLen: len(user.Content), Parent: w.Trace}, starting{Kind: reqJobTask, Task: user.Content})
		default:
			if w.Prompt.MCPServers != nil {
				t.NextMCP = w.Prompt.MCPServers
			}
			if t.NextMCP != nil {
				t.MCP, t.NextMCP = t.NextMCP, nil
			}
			t.Trace = w.Trace
			return t.begin(turnStart{Kind: session.WakePrompt, PromptLen: len(user.Content), Parent: w.Trace},
				starting{Kind: session.WakePrompt, User: user, Auth: w.Prompt.Auth, State: w.Prompt.State})
		}
	case session.WakeResume:
		return t.begin(turnStart{Kind: session.WakeResume, Resumes: len(w.Resume.Responses), Parent: t.Trace, Link: w.Trace},
			starting{Kind: session.WakeResume, Resume: w.Resume.Responses, Auth: w.Resume.Auth, State: w.Resume.State})
	case session.WakeClose:
		t.Phase = phaseClosed
	}
	if t.Phase == phaseRunning {
		return request{}
	}
	return t.between()
}

// reqJobTask is the kind of a worker's turn.
const reqJobTask = "task"

// begin asks for the span of the turn s.
func (t *sessionState) begin(ts turnStart, s starting) request {
	t.Starting = &s
	return t.ask(request{Kind: reqBegin, Turn: ts})
}

// started runs the turn whose span began: a run goes on with its running
// turn where it waited, a worker runs its job, and a prompt or resume
// commits what it brings and runs the turn's loop.
func (t *sessionState) started() request {
	s := *t.Starting
	t.Starting = nil
	if s.Kind == "continue" {
		return t.loop()
	}
	t.queueState(s.State)
	t.Mounts = s.Auth.Apply(t.Mounts)
	t.Terminal, t.Err, t.Result, t.Finished = "", nil, "", false
	t.Phase, t.Resume = phaseRunning, s.Resume
	if s.Kind == reqJobTask {
		return t.ask(request{Kind: reqJob, Job: t.Worker, Task: s.Task})
	}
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

// worked ends a worker's turn with its job's output or failure.
func (t *sessionState) worked(out string, err error) request {
	t.Err, t.Result, t.Terminal = err, out, session.Complete
	if err != nil {
		t.Result, t.Terminal = err.Error(), session.Failed
		t.emit(session.FailureEvent(err))
	} else {
		t.emit(session.Event{Type: session.EventComplete})
	}
	return t.endTurn()
}

// loop is the turn's loop: run the open round's calls, wait on their jobs,
// park on a call, commit the round, and once no round is open take the
// wakes queued (waiting for one while the finished turn waits on its
// jobs) and check how the turn goes on.
func (t *sessionState) loop() request {
	rd := t.Round
	if rd == nil {
		if len(t.Resume) > 0 {
			return t.fail(unknownAnswer(t.Resume, ""))
		}
		return t.ask(request{Kind: reqTake, Block: t.Finished && len(t.Jobs) > 0})
	}
	if rd.Complete() {
		return t.commit(tacklr.CommitIn{Round: rd}, commitRound)
	}
	runs, err := runs(rd, t.Resume)
	t.Resume = nil
	if err != nil {
		return t.fail(err)
	}
	if len(runs) == 0 && slices.ContainsFunc(rd.Calls, tacklr.Call.Waits) {
		if runs = t.jobRuns(rd); len(runs) == 0 {
			return t.ask(request{Kind: reqTake, Block: true})
		}
	}
	if len(runs) == 0 {
		t.Phase = phaseParked
		park := rd.Calls[rd.Parked()].Park
		t.emit(session.Event{Type: session.EventInterrupt, MessageID: park.InterruptID, Data: park.Data})
		return t.endTurn()
	}
	for i := range runs {
		runs[i].Jobs = t.jobIDs()
	}
	return t.ask(request{Kind: reqTools, Calls: runs})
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
		t.Terminal = session.Complete
		t.emit(session.Event{Type: session.EventComplete})
		return t.endTurn()
	case t.Finished:
		return t.loop()
	}
	return t.ask(request{Kind: reqInfer})
}

// commit asks to commit in, with the host values not committed yet.
func (t *sessionState) commit(in tacklr.CommitIn, why commitFor) request {
	in.State, t.For = t.HostState, why
	return t.ask(request{Kind: reqCommit, Commit: in})
}

// committed goes on after a commit, or fails the turn with its error.
func (t *sessionState) committed(err error) request {
	if err != nil {
		return t.fail(err)
	}
	t.HostState = nil
	switch t.For {
	case commitRound:
		rd := t.Round
		if t.Round = nil; len(rd.Calls) == 0 {
			t.Result, t.Finished = rd.Reply.Result, true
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
		return t.ask(request{Kind: reqTake})
	}
	return t.fail(err)
}

// fail ends the turn with err. A cancel also drops the inbox and the
// queued MCP servers, and stops the session's jobs.
func (t *sessionState) fail(err error) request {
	t.Err, t.Terminal = err, session.Failed
	if errors.Is(err, context.Canceled) {
		t.Inbox, t.NextMCP = nil, nil
		t.cancelJobs()
	}
	t.emit(session.FailureEvent(err))
	return t.endTurn()
}

// endTurn ends the turn's span and goes on between turns.
func (t *sessionState) endTurn() request {
	if t.Terminal != "" {
		t.Phase = phaseIdle
	}
	t.effects = append(t.effects, effect{EndTurn: t.outcome(), Err: t.Err})
	return t.between()
}

// ask records the step the session waits on.
func (t *sessionState) ask(r request) request {
	t.Await = r.Kind
	return r
}

func (t *sessionState) emit(ev session.Event) {
	t.effects = append(t.effects, effect{Emit: &ev})
}

// runs is the calls of rd to run next, in call order. While a call is
// parked nothing else runs; once resume answers it, it runs with every
// call that has not run yet. An answer to no parked call is an error.
func runs(rd *tacklr.Round, resume map[string][]byte) ([]tacklr.Call, error) {
	parked, id := rd.Parked(), ""
	if parked >= 0 {
		id = rd.Calls[parked].Park.InterruptID
	}
	if err := unknownAnswer(resume, id); err != nil {
		return nil, err
	}
	var out []tacklr.Call
	for i, c := range rd.Calls {
		switch {
		case i == parked:
			answer, ok := resume[id]
			if !ok {
				return nil, nil
			}
			c.Answer = answer
		case !c.Pending():
			continue
		}
		out = append(out, c)
	}
	return out, nil
}

// unknownAnswer is an error for an answer in resume other than to id;
// every answer is unknown when id is empty, as no call is parked.
func unknownAnswer(resume map[string][]byte, id string) error {
	for key := range resume {
		if key != id || id == "" {
			return fmt.Errorf("no tool call id found for interrupt %s: %w", key, tacklr.ErrInterruptNotFound)
		}
	}
	return nil
}

// jobRuns gives each call of rd whose job ended the job's result, in call
// order, and drops those jobs.
func (t *sessionState) jobRuns(rd *tacklr.Round) []tacklr.Call {
	var out []tacklr.Call
	for _, c := range rd.Calls {
		k := slices.IndexFunc(t.Jobs, func(j jobRef) bool { return j.Ended && j.Call == c.Key() })
		if k < 0 {
			continue
		}
		res := t.Jobs[k].Result
		c.JobEnd = &res
		out = append(out, c)
		t.Jobs = slices.Delete(t.Jobs, k, k+1)
	}
	return out
}

// record puts each call that ran back on the open round, and starts and
// cancels the jobs each one asks for. A turn parks on one call: a call
// that parks after the first, in call order, counts for nothing and runs
// again after the resume. Every call is kept before a call's error fails
// the turn.
func (t *sessionState) record(calls []tacklr.Call) error {
	rd := t.Round
	var errs []error
	for _, c := range calls {
		if c.Err != nil {
			errs = append(errs, c.Err)
			continue
		}
		i := slices.IndexFunc(rd.Calls, func(rc tacklr.Call) bool { return rc.Key() == c.Key() })
		if c.Parked() && rd.Parked() >= 0 && rd.Parked() != i {
			rd.Calls[i] = tacklr.NewCall(c.Tool, c.Timeout)
			continue
		}
		rd.Calls[i] = c
		for _, id := range c.Cancels {
			if k := slices.IndexFunc(t.Jobs, func(j jobRef) bool { return j.ID == session.ID(id) }); k >= 0 {
				t.effects = append(t.effects, effect{Cancel: t.Jobs[k].ID})
				t.Jobs = slices.Delete(t.Jobs, k, k+1)
			}
		}
		for _, s := range c.Starts {
			call := ""
			if s.ID == c.Await {
				call = c.Key()
			}
			t.Jobs = append(t.Jobs, jobRef{ID: session.ID(s.ID), Name: s.Name, Call: call})
			t.effects = append(t.effects, effect{Start: &s})
		}
	}
	return errors.Join(errs...)
}

// jobEnded records end: the waiting call's result, or for a background job
// an inbox message. A job the session no longer runs is dropped.
func (t *sessionState) jobEnded(end session.JobEnd) {
	i := slices.IndexFunc(t.Jobs, func(j jobRef) bool { return j.ID == end.ID })
	if i < 0 {
		return
	}
	if j := &t.Jobs[i]; j.Call != "" {
		j.Ended, j.Result = true, end.Result
		return
	}
	verb := "completed"
	if end.Result.Failed {
		verb = "failed"
	}
	j := t.Jobs[i]
	t.Inbox = append(t.Inbox, &message.Message{Role: message.RoleUser, Content: fmt.Sprintf("Job %s (%s) %s:\n%s", j.ID, j.Name, verb, end.Result.Output)})
	t.Jobs = slices.Delete(t.Jobs, i, i+1)
}

// cancelJobs stops every job the session runs and forgets them.
func (t *sessionState) cancelJobs() {
	for _, j := range t.Jobs {
		if !j.Ended {
			t.effects = append(t.effects, effect{Cancel: j.ID})
		}
	}
	t.Jobs = nil
}

// jobIDs are the running jobs' ids, in start order.
func (t *sessionState) jobIDs() []string {
	ids := make([]string, len(t.Jobs))
	for i, j := range t.Jobs {
		ids[i] = string(j.ID)
	}
	return ids
}

// steer queues a prompt onto the turn, with its credentials and state.
func (t *sessionState) steer(p session.Prompt) {
	t.Inbox = append(t.Inbox, userMessage(p))
	t.Mounts = p.Auth.Apply(t.Mounts)
	t.queueState(p.State)
	if p.MCPServers != nil {
		t.NextMCP = p.MCPServers
	}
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
func userMessage(p session.Prompt) *message.Message {
	if p.UserMessage != nil {
		return p.UserMessage
	}
	return &message.Message{Role: message.RoleUser, Content: p.Text}
}
