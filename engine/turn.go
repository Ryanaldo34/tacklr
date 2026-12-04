package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// toolTimeoutMargin is what a call's step adds to its tool's own timeout:
// the step also builds or reads the harness around the call.
const toolTimeoutMargin = time.Minute

// errSuspended is a run that ended because the session had nothing to do:
// its next run starts from the State it suspended with.
var errSuspended = errors.New("engine: session suspended")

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

// sessionState is a session's state across its turns: its phase, the open
// round, the inbox, its jobs, and how its last turn ended. The checkpoint
// holds what committed. It encodes as JSON in suspend entries, and a run
// starts from the last one.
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
	// Held are the wakes that wait for the running turn to end (a resume,
	// a close).
	Held []session.Wake
	// Trace is the trace of the turn that runs or is parked: the context
	// of the request that sent its prompt.
	Trace telemetry.Carrier
	// Span is the context of the turn's running span: each step and each
	// job the turn starts runs in it.
	Span telemetry.Carrier
	// cancelled says a cancel came in while the turn ran.
	cancelled bool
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

// turns runs the session from its state until it suspends, or ends: a task
// session once its task's turn ended and is not parked, any other once it
// is closed. A session that ends stops the jobs that still run; one that
// suspends returns errSuspended, and its jobs go on.
func (r *run) turns() (string, error) {
	t := r.state
	if t.Phase == phaseRunning {
		t.Span = r.beginTurn(turnStart{Kind: "continue", Parent: t.Trace})
		r.drive(nil, nil)
		r.endTurn()
	}
	for !r.suspended && t.Phase != phaseClosed && !(t.Task && t.Terminal != "" && t.Phase != phaseParked) {
		var w session.Wake
		if len(t.Held) > 0 {
			w, t.Held = t.Held[0], t.Held[1:]
		} else {
			w = r.next(true)
		}
		r.handle(w)
	}
	if r.suspended {
		return "", errSuspended
	}
	r.cancelJobs()
	if t.Task && t.Terminal == session.Failed {
		return "", t.Err
	}
	return t.Result, nil
}

// handle is what one wake does, given the session's phase: the one place
// that decides it.
//
//   - A job's end is its waiting call's result or, for a background job,
//     an inbox message.
//   - A cancel stops a running turn; otherwise it stops the session's jobs
//     and drops its inbox, and fails a parked turn.
//   - A prompt steers a running or parked turn; otherwise it starts a turn
//     (a worker session runs its job).
//   - A resume or a close waits for a running turn to end; then a resume
//     runs the turn with its answers, and a close closes the session.
func (r *run) handle(w session.Wake) {
	t := r.state
	switch w.Kind {
	case session.WakeJob:
		t.jobEnded(w.Job)
	case session.WakeCancel:
		if t.Phase == phaseRunning {
			t.cancelled = true
			return
		}
		r.cancelJobs()
		t.Inbox, t.NextMCP = nil, nil
		if t.Phase == phaseParked {
			t.HostState = nil
			t.Phase, t.Terminal, t.Err = phaseIdle, session.Failed, context.Canceled
			r.emit(session.FailureEvent(context.Canceled))
		}
	case session.WakePrompt:
		switch {
		case t.Phase == phaseRunning || t.Phase == phaseParked:
			t.steer(w.Prompt)
		case t.Worker != "":
			t.Trace = w.Trace
			r.runWorker(userMessage(w.Prompt).Content)
		default:
			if w.Prompt.MCPServers != nil {
				t.NextMCP = w.Prompt.MCPServers
			}
			if t.NextMCP != nil {
				t.MCP, t.NextMCP = t.NextMCP, nil
			}
			t.Trace = w.Trace
			r.runTurn(turnStart{Kind: session.WakePrompt, Parent: w.Trace}, userMessage(w.Prompt), nil, w.Prompt.Auth, w.Prompt.State)
		}
	case session.WakeResume:
		if t.Phase == phaseRunning {
			t.Held = append(t.Held, w)
			return
		}
		r.runTurn(turnStart{Kind: session.WakeResume, Parent: t.Trace, Link: w.Trace}, nil, w.Resume.Responses, w.Resume.Auth, w.Resume.State)
	case session.WakeClose:
		if t.Phase == phaseRunning {
			t.Held = append(t.Held, w)
			return
		}
		t.Phase = phaseClosed
	}
}

// pump handles every wake the mailbox holds, without blocking; with block,
// it first waits for one, and suspends the run when there is none.
func (r *run) pump(block bool) {
	for w := r.next(block); w.Kind != ""; w = r.next(false) {
		r.handle(w)
	}
}

// runTurn starts a turn: user is its prompt; resume, the answers to its
// park.
func (r *run) runTurn(ts turnStart, user *message.Message, resume map[string][]byte, auth session.AuthContext, hostState map[string]any) {
	t := r.state
	if user != nil {
		ts.PromptLen = len(user.Content)
	}
	ts.Resumes = len(resume)
	t.Span = r.beginTurn(ts)
	t.queueState(hostState)
	t.Mounts = auth.Apply(t.Mounts)
	t.Terminal, t.Err, t.Result, t.Finished, t.cancelled = "", nil, "", false, false
	r.drive(user, resume)
	r.endTurn()
}

// drive runs the turn until it parks, ends, or a suspend stops it, and
// sets the phase it leaves the session in.
func (r *run) drive(user *message.Message, resume map[string][]byte) {
	r.state.Phase = phaseRunning
	r.turn(user, resume)
	if r.state.Terminal != "" {
		r.state.Phase = phaseIdle
	}
}

// runWorker runs a worker session's task as its job.
func (r *run) runWorker(task string) {
	t := r.state
	t.Span = r.beginTurn(turnStart{Kind: session.WakePrompt, PromptLen: len(task), Parent: t.Trace})
	defer r.endTurn()
	out, err := r.job(t.Worker, task)
	t.Err, t.Result, t.Terminal = err, out, session.Complete
	if err != nil {
		t.Result, t.Terminal = err.Error(), session.Failed
		r.emit(session.FailureEvent(err))
		return
	}
	r.emit(session.Event{Type: session.EventComplete})
}

// fail ends the turn with err. A cancel also drops the inbox and the
// queued MCP servers, and stops the session's jobs.
func (r *run) fail(err error) {
	t := r.state
	t.Err, t.Terminal = err, session.Failed
	if errors.Is(err, context.Canceled) {
		t.Inbox, t.NextMCP = nil, nil
		r.cancelJobs()
	}
	r.emit(session.FailureEvent(err))
}

// interrupted takes the wakes queued now (or waits for one) and reports
// whether they stopped the turn: a cancel fails it, a suspend stops it.
func (r *run) interrupted(block bool) bool {
	r.pump(block)
	if r.state.cancelled {
		r.state.cancelled = false
		r.fail(context.Canceled)
		return true
	}
	return r.suspended
}

// committed commits in with the host values the turn has not committed
// yet, and fails the turn when the commit fails.
func (r *run) committed(in tacklr.CommitIn) bool {
	in.State = r.state.HostState
	if err := r.commit(in); err != nil {
		r.fail(err)
		return false
	}
	r.state.HostState = nil
	return true
}

// turn is the turn's loop: commit the prompt, ask the model, run the
// reply's calls and start their jobs, park on a call, commit the round,
// and end the turn.
func (r *run) turn(user *message.Message, resume map[string][]byte) {
	t := r.state
	var first tacklr.CommitIn
	if user != nil {
		first.Users = []*message.Message{user}
		first.Round, t.Round = t.Round, nil
	}
	if (first.Round != nil || first.Users != nil || t.HostState != nil) && !r.committed(first) {
		return
	}
	refit := false
	for {
		if rd := t.Round; rd != nil {
			if rd.Complete() {
				if !r.committed(tacklr.CommitIn{Round: rd}) {
					return
				}
				if t.Round = nil; len(rd.Calls) == 0 {
					t.Result, t.Finished = rd.Reply.Result, true
				}
				continue
			}
			runs, err := t.runs(rd, resume)
			resume = nil
			if err != nil {
				r.fail(err)
				return
			}
			if len(runs) == 0 && slices.ContainsFunc(rd.Calls, tacklr.Call.Waits) {
				if runs = t.jobRuns(rd); len(runs) == 0 {
					if r.interrupted(true) {
						return
					}
					continue
				}
			}
			if len(runs) == 0 {
				t.Phase = phaseParked
				park := rd.Calls[rd.Parked()].Park
				r.emit(session.Event{Type: session.EventInterrupt, MessageID: park.InterruptID, Data: park.Data})
				return
			}
			for i := range runs {
				runs[i].Jobs = t.jobIDs()
			}
			if err := r.record(rd, r.tools(runs)); err != nil {
				r.fail(err)
				return
			}
			continue
		}
		if len(resume) > 0 {
			r.fail(unknownAnswer(resume, ""))
			return
		}
		if r.interrupted(t.Finished && len(t.Jobs) > 0) {
			return
		}
		if len(t.Inbox) > 0 {
			users := t.Inbox
			t.Inbox = nil
			if !r.committed(tacklr.CommitIn{Users: users}) {
				return
			}
			t.Finished = false
		}
		if t.Finished && len(t.Jobs) == 0 {
			t.Terminal = session.Complete
			r.emit(session.Event{Type: session.EventComplete})
			return
		}
		if !t.Finished && !r.ask(&refit) {
			return
		}
	}
}

// ask asks the model for the turn's next reply, the turn's next round: one
// of calls, or an answer, which finishes the turn once it commits. A
// request over the window collapses it and asks again once (refit). It
// reports whether the turn goes on.
func (r *run) ask(refit *bool) bool {
	t := r.state
	reply, err := r.infer()
	switch {
	case errors.Is(err, session.ErrContextLength) && !*refit:
		*refit = true
		return r.committed(tacklr.CommitIn{Collapse: true})
	case err != nil:
		r.fail(err)
		return false
	}
	t.Round, *refit = tacklr.NewRound(reply), false
	return true
}

// runs is the calls of rd to run next, in call order. While a call is
// parked nothing else runs; once resume answers it, it runs with every
// call that has not run yet. An answer to no parked call is an error.
func (t *sessionState) runs(rd *tacklr.Round, resume map[string][]byte) ([]tacklr.Call, error) {
	parked, id := rd.Parked(), ""
	if parked >= 0 {
		id = rd.Calls[parked].Park.InterruptID
	}
	if err := unknownAnswer(resume, id); err != nil {
		return nil, err
	}
	var runs []tacklr.Call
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
		runs = append(runs, c)
	}
	return runs, nil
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
	var runs []tacklr.Call
	for _, c := range rd.Calls {
		k := slices.IndexFunc(t.Jobs, func(j jobRef) bool { return j.Ended && j.Call == c.Key() })
		if k < 0 {
			continue
		}
		res := t.Jobs[k].Result
		c.JobEnd = &res
		runs = append(runs, c)
		t.Jobs = slices.Delete(t.Jobs, k, k+1)
	}
	return runs
}

// record puts each call the step ran back on rd, and starts and cancels
// the jobs each one asks for. A turn parks on one call: a call that parks
// after the first, in call order, counts for nothing and runs again after
// the resume. Every call is kept before a call's error fails the turn.
func (r *run) record(rd *tacklr.Round, calls []tacklr.Call) error {
	t := r.state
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
				r.cancel(t.Jobs[k].ID)
				t.Jobs = slices.Delete(t.Jobs, k, k+1)
			}
		}
		for _, s := range c.Starts {
			call := ""
			if s.ID == c.Await {
				call = c.Key()
			}
			t.Jobs = append(t.Jobs, jobRef{ID: session.ID(s.ID), Name: s.Name, Call: call})
			r.start(s)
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
func (r *run) cancelJobs() {
	for _, j := range r.state.Jobs {
		if !j.Ended {
			r.cancel(j.ID)
		}
	}
	r.state.Jobs = nil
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
