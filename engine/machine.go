package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// phase is where a session is between its wakes.
type phase string

const (
	// phaseIdle is a session with no turn: it waits for a prompt.
	phaseIdle phase = ""
	// phaseRunning is a session whose turn runs. A run that starts in it
	// goes on with the turn a suspend stopped.
	phaseRunning phase = "running"
	// phaseParked is a session whose turn waits on its user to answer its
	// calls' asks.
	phaseParked phase = "parked"
	// phaseExpired is a session whose turn waits for user credentials
	// that lapsed (Expired): a wake that renews them runs the calls that
	// stopped on them again.
	phaseExpired phase = "expired"
	// phaseClosed is a session that was closed: it takes no more turns.
	phaseClosed phase = "closed"
)

// requestKind is the kind of step a session asks for next.
type requestKind string

const (
	// reqTake takes wakes from the mailbox, in Seq order: between turns
	// the oldest one; while a turn runs every one up to its first cancel.
	// With Block, a run that finds none suspends.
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

// brainWrite is a write a step asks of the agent's brain: a record to
// keep, or, after a close, forgetting the messages the session saved. The
// runner carries a step's brain writes out once its entry is logged, and
// again after a crash until the next entry: each is idempotent.
type brainWrite struct {
	Keep   *tacklr.Keep `json:"keep,omitempty"`
	Forget bool         `json:"forget,omitempty"`
}

// output is what a step does, in order: an event it emits, the start or
// end of its turn's span with its outcome, stop a job or a specialist, or
// a write to other sessions that goes in its entry's append: start a
// specialist, tell the parent how the session ended, send a wake to each
// of the session's children (a close, a renewal), or to the root of its
// tree (a renewal).
type output struct {
	Emit     *session.Event
	Begin    *starting
	EndTurn  string
	Err      *session.Failure
	Start    *tacklr.JobStart
	Cancel   *jobRef
	Deliver  *tacklr.JobEnd
	Children *wake
	Root     *wake
}

// input is the result of the step a session asked for: a step's result
// and error; a take has none. A Tools step's calls are those that ran;
// Err is why the others did not.
type input struct {
	Round *tacklr.Round
	Calls []tacklr.Call
	Err   error
}

// commitFor is what a commit the session waits on was for.
type commitFor string

const (
	commitFirst commitFor = "first"
	commitRound commitFor = "round"
	commitInbox commitFor = "inbox"
)

// starting is a turn that starts: a prompt's (a specialist's task is its
// prompt), a resume's, or the running turn a run goes on with
// (turnContinue). Link is the request that resumed it, or the span of the
// run that stopped.
type starting struct {
	Kind  wakeKind
	User  *message.Message
	Auth  AuthContext
	State map[string]any
	Link  telemetry.Carrier
}

// turnContinue is the kind of the span of a running turn that a new run
// goes on with.
const turnContinue wakeKind = "continue"

// sessionState is a session as data: its phase, its mailbox, the open
// round, the inbox, its jobs, how its last turn ended, the step it waits
// on and the brain writes of the last. advance takes each step's result
// and gives the next step; it does no I/O. Every step's entry in the log holds the state
// after it (the engine row), so a run starts from the state at the log's
// tail.
type sessionState struct {
	SessionID session.ID `json:"sessionId"`
	identity
	Phase phase `json:"phase,omitempty"`

	Inbox []*message.Message `json:"inbox,omitempty"`
	// HostState is host values not yet committed. The next commit writes
	// them into the session's user state.
	HostState map[string]any `json:"hostState,omitempty"`
	// Round is the open round: each call's last outcome.
	Round *tacklr.Round `json:"round,omitempty"`
	// Finished says the model ended the running turn, which waits on its
	// jobs.
	Finished bool `json:"finished,omitempty"`
	// Expired is the user credentials the turn waits for in
	// phaseExpired.
	Expired *mount.Expired `json:"expired,omitempty"`
	// MCP are the session's own MCP servers: its creator's, or the last
	// prompt's that named some.
	MCP []session.MCPServer `json:"mcp,omitempty"`
	// AutoApprove is the session's auto-approve, which each call it runs
	// gets (tacklr.CallIn.AutoApprove).
	AutoApprove bool `json:"autoApprove,omitempty"`

	// Result is how the last turn ended: its answer, or its failure's
	// text.
	Result   string           `json:"result,omitempty"`
	Terminal State            `json:"terminal,omitempty"`
	Err      *session.Failure `json:"err,omitempty"`
	// Jobs are the session's running jobs and specialists, in start
	// order: the one record of their lifecycle.
	Jobs []jobRef `json:"jobs,omitempty"`
	// Trace is the trace of the turn that runs or is parked: the context
	// of the request that sent its prompt.
	Trace telemetry.Carrier `json:"trace,omitempty"`

	// Next is the step the session waits on.
	Next request `json:"next"`
	// For is what the commit it waits on is for.
	For commitFor `json:"for,omitempty"`
	// Held is the close the session took while its turn ran: it applies
	// it once the turn ends or parks.
	Held []wake `json:"held,omitempty"`
	// TakenThrough is the Seq of the last wake the session took: its
	// mailbox is the wakes after it.
	TakenThrough session.Seq `json:"takenThrough,omitempty"`
	// Mail is the mailbox: the wakes logged after TakenThrough, in Seq
	// order. The log holds them, so the state's row does not.
	Mail []queued `json:"-"`
	// Ended says the session ended: it takes no wake but a close.
	Ended bool `json:"ended,omitempty"`
	// Writes are the brain writes of the last step, for the runner.
	Writes []brainWrite `json:"writes,omitempty"`
}

// newState is the state of a new session: its identity, and the host
// state it was created with. It waits for a wake.
func newState(id session.ID, ident identity, hostState map[string]any) *sessionState {
	return &sessionState{SessionID: id, identity: ident, HostState: maps.Clone(hostState), Next: request{Kind: reqTake, Block: true}}
}

// closed reports whether the session was delivered a close: it closed,
// holds one, or has one in its mailbox. Clients no longer find it.
func (t *sessionState) closed() bool {
	isClose := func(w wake) bool { return w.Kind == wakeClose }
	return t.Phase == phaseClosed || slices.ContainsFunc(t.Held, isClose) || slices.ContainsFunc(t.Mail, func(q queued) bool { return isClose(q.Wake) })
}

// clone is a copy of the state as its log has it, with its mailbox, for a
// step to advance. A state the engine encoded always reads back.
func (t *sessionState) clone() *sessionState {
	next := &sessionState{Mail: t.Mail}
	_ = json.Unmarshal(encode(t), next)
	return next
}

// jobKind says what runs a job of the session: a goroutine of the
// session's (a job a call queued), or a child session (a specialist).
type jobKind string

const (
	jobQueued     jobKind = "job"
	jobSpecialist jobKind = "specialist"
)

// jobRef is one job or specialist the session runs. A queued job has the
// call that queued it, whose tool runs again to get the job back after a
// restart (tacklr.Harness.Replay); its Name is its key. Expired is the
// credentials a job waits for once they lapsed in it.
type jobRef struct {
	ID      session.ID        `json:"id"`
	Name    string            `json:"name"`
	Kind    jobKind           `json:"kind"`
	Call    *message.ToolCall `json:"call,omitempty"`
	Expired *mount.Expired    `json:"expired,omitempty"`
}

// status is the session's status as the state holds it.
func (t *sessionState) status() Status {
	st := Status{
		ID:          t.SessionID,
		Parent:      t.Parent,
		Specialist:  t.Specialist,
		State:       Running,
		Result:      t.Result,
		Asks:        t.Round.Asks(),
		Expired:     t.expired(),
		AutoApprove: t.AutoApprove,
	}
	switch {
	case t.Terminal != "":
		st.State = t.Terminal
	case t.Phase == phaseClosed:
		st.State = Complete
	}
	return st
}

// expired is the credentials the session waits for: its turn's, and its
// jobs', each once; nil when it waits for none.
func (t *sessionState) expired() *mount.Expired {
	var all []*mount.Expired
	if t.Phase == phaseExpired {
		all = append(all, t.Expired)
	}
	for _, j := range t.Jobs {
		if j.Expired != nil {
			all = append(all, j.Expired)
		}
	}
	if len(all) == 0 {
		return nil
	}
	out := &mount.Expired{}
	for _, e := range all {
		out.Credentials = append(out.Credentials, e.Credentials...)
	}
	slices.Sort(out.Credentials)
	out.Credentials = slices.Compact(out.Credentials)
	return out
}

// outcome is how the last turn ended, for its span: parked, waiting for
// credentials, cancelled, failed, or ok.
func (t *sessionState) outcome() string {
	switch {
	case t.Phase == phaseParked:
		return telemetry.OutcomeParked
	case t.Phase == phaseExpired:
		return telemetry.OutcomeExpired
	case t.Err != nil && t.Err.Kind == session.FailCancelled:
		return telemetry.OutcomeCancelled
	case t.Terminal == Failed:
		return telemetry.OutcomeError
	}
	return telemetry.OutcomeOK
}

// jobs are the running jobs and specialists, in start order.
func (t *sessionState) jobs() []tacklr.Job {
	out := make([]tacklr.Job, len(t.Jobs))
	for i, j := range t.Jobs {
		out[i] = tacklr.Job{ID: string(j.ID), Name: j.Name}
	}
	return out
}

// advance takes the result of the step the session waits on, asks for
// the next (Next), and gives what the runner does with the step, in
// order. A take takes its wakes out of Mail. Writes are the brain writes
// of this step alone: the runner carried out the last step's before it.
func (t *sessionState) advance(in input) []output {
	t.Writes = nil
	s := &stepper{sessionState: t}
	t.Next = s.step(in)
	return s.outs
}

// stepper is one advance of a session's state: the state, and what the
// step does, in order, as it changes it.
type stepper struct {
	*sessionState
	outs []output
}

func (t *stepper) step(in input) request {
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
		if errors.Is(in.Err, tacklr.ErrAuthExpired) {
			return t.lapse(in.Err)
		}
		if in.Err != nil {
			return t.failed(in.Err)
		}
		return t.loop()
	}
	running := t.Phase == phaseRunning
	n := len(t.Mail)
	switch i := slices.IndexFunc(t.Mail, func(q queued) bool { return q.Wake.Kind == wakeCancel }); {
	case !running:
		n = min(n, 1)
	case i >= 0:
		n = i + 1
	}
	taken := t.Mail[:n:n]
	if t.Mail = t.Mail[n:]; n > 0 {
		t.TakenThrough = taken[n-1].Seq
	}
	if !running {
		return t.apply(taken[0].Wake)
	}
	cancelled := false
	for _, q := range taken {
		switch w := q.Wake; w.Kind {
		case wakeClose:
			t.Held = append(t.Held, w)
		default:
			cancelled = cancelled || w.Kind == wakeCancel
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

// between is the session between its turns: it applies the wakes it
// held while its turn ran; it ends once it is closed, or once its task's
// turn ended and is not parked, stopping its jobs and specialists, and an
// ended specialist's session tells its parent how it ended. Else it waits
// for a wake.
func (t *stepper) between() request {
	if len(t.Held) > 0 {
		w := t.Held[0]
		t.Held = t.Held[1:]
		return t.apply(w)
	}
	if !t.Ended && (t.Phase == phaseClosed || t.Task && t.Terminal != "" && t.Phase != phaseParked) {
		t.cancelJobs()
		t.Ended = true
		t.emit(session.Event{Type: session.EventEnded})
		if t.Task {
			end := tacklr.JobEnd{Job: tacklr.Job{ID: string(t.SessionID), Name: t.Specialist}, Output: t.Result, Failed: t.Terminal == Failed}
			t.outs = append(t.outs, output{Deliver: &end})
		}
	}
	return request{Kind: reqTake, Block: true}
}

// apply is what a wake does, by the session's phase: the one place that
// decides it.
//
//   - A job's or a specialist's end is its waiting call's result or,
//     for one no call waits on, an inbox message.
//   - A cancel stops the session's jobs and specialists; it fails a parked turn or one
//     that waits for credentials, and the running turn once the wakes
//     taken with it are applied.
//   - A prompt sets the session's auto-approve when it brings one, and
//     steers a running or parked turn; otherwise it starts a turn.
//   - A resume gives its answer to the call that asks for it, and runs a
//     parked turn on with it; its mounts and state apply in any phase.
//   - A job's lapse makes the job wait for its credentials.
//   - A prompt, a resume, and the host's renewal of what a waiting turn's
//     step or a job stopped on run that step or job again (renews), and
//     renew the rest of the session's tree (renewTree).
//   - A close closes the session and cleans up after it. A running turn
//     holds it until it ends or parks.
//   - An ended session takes only a close, and a closed one nothing.
func (t *stepper) apply(w wake) request {
	if t.Phase == phaseClosed || t.Ended && w.Kind != wakeClose {
		return t.between()
	}
	renewed := w.Kind == wakeRenewed || t.Phase == phaseExpired && renews(w, t.Expired)
	for i, j := range t.Jobs {
		if j.Expired != nil && renews(w, j.Expired) {
			t.Jobs[i].Expired, renewed = nil, true
		}
	}
	if renewed {
		t.emit(session.Event{Type: session.EventRenewed})
		t.renewTree(w)
	}
	switch w.Kind {
	case wakeJob:
		t.jobEnded(w.Job)
	case wakeCancel:
		t.emit(session.Event{Type: session.EventCancelled})
		switch t.Phase {
		case phaseRunning:
			return request{}
		case phaseParked, phaseExpired:
			return t.fail(failure(context.Canceled))
		}
		t.cancel()
	case wakeLapsed:
		if i := slices.IndexFunc(t.Jobs, func(j jobRef) bool { return string(j.ID) == w.Job.ID }); i >= 0 {
			t.Jobs[i].Expired = w.Expired
			t.emit(session.Event{Type: session.EventExpired, Expired: w.Expired})
		}
	case wakePrompt:
		if p := w.Prompt.AutoApprove; p != nil {
			t.AutoApprove = *p
		}
		if w.Prompt.MCPServers != nil {
			t.MCP = w.Prompt.MCPServers
		}
		if t.Phase != phaseIdle {
			t.steer(w.Prompt)
			break
		}
		t.Trace = w.Trace
		return t.begin(starting{Kind: wakePrompt, User: userMessage(w.Prompt), Auth: w.Prompt.Auth, State: w.Prompt.State})
	case wakeResume:
		r := w.Resume
		if err := t.Round.Answer(r.CallID, r.Answer); err == nil && t.Phase == phaseParked {
			return t.begin(starting{Kind: wakeResume, Auth: r.Auth, State: r.State, Link: w.Trace})
		}
		t.Mounts = r.Auth.apply(t.Mounts)
		t.queueState(r.State)
	case wakeClose:
		t.Phase = phaseClosed
		t.cancelJobs()
		t.emit(session.Event{Type: session.EventClosed})
		t.outs = append(t.outs, output{Children: &wake{Kind: wakeClose}})
		t.Writes = append(t.Writes, brainWrite{Forget: true})
	}
	switch {
	case t.Phase == phaseExpired && renews(w, t.Expired):
		return t.renew(w)
	case t.Phase == phaseRunning:
		return request{}
	}
	return t.between()
}

// renewTree renews the rest of the session's tree after w renewed what
// the session waited for: the host's renewal goes on down to the
// session's children; a prompt or a resume renews the whole tree from its
// root, which sends it down.
func (t *stepper) renewTree(w wake) {
	r := &wake{Kind: wakeRenewed, Renewed: w.Renewed, Trace: w.Trace}
	if w.Kind == wakeRenewed || t.Parent == "" {
		t.outs = append(t.outs, output{Children: r})
		return
	}
	t.outs = append(t.outs, output{Root: r})
}

// lapse makes the turn wait for the user credentials that lapsed in a
// call (err): the call has no result, so it runs again once they are
// renewed. The turn's span ends, and the subscribers get what expired.
func (t *stepper) lapse(err error) request {
	exp := expiredOf(err)
	t.Expired, t.Phase = exp, phaseExpired
	t.emit(session.Event{Type: session.EventExpired, Expired: exp})
	return t.endTurn()
}

// renew runs the turn on after w renewed what it waited for: a new span
// of the turn starts, linked to w's request, and the round's calls that
// may run now run.
func (t *stepper) renew(w wake) request {
	t.Phase, t.Expired = phaseRunning, nil
	t.outs = append(t.outs, output{Begin: &starting{Kind: w.Kind, Link: w.Trace}})
	return t.loop()
}

// expiredOf is the *mount.Expired that names what lapsed in err, or one
// that names nothing.
func expiredOf(err error) *mount.Expired {
	if exp, ok := errors.AsType[*mount.Expired](err); ok {
		return exp
	}
	return &mount.Expired{}
}

// renews reports whether w ends a wait for exp: any prompt or resume, and
// the host's renewal of one of exp's credentials, or of any, or of one
// when exp names none.
func renews(w wake, exp *mount.Expired) bool {
	return w.Kind == wakePrompt || w.Kind == wakeResume ||
		w.Kind == wakeRenewed && (len(w.Renewed) == 0 || len(exp.Credentials) == 0 || slices.ContainsFunc(w.Renewed, func(name string) bool { return slices.Contains(exp.Credentials, name) }))
}

// begin starts the turn s: its span begins, and it commits what it
// brings and runs the turn's loop.
func (t *stepper) begin(s starting) request {
	t.outs = append(t.outs, output{Begin: &s})
	t.queueState(s.State)
	t.Mounts = s.Auth.apply(t.Mounts)
	t.Terminal, t.Err, t.Result, t.Finished = "", nil, "", false
	t.Phase = phaseRunning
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

// loop is the turn's loop: run the open round's calls that may run, wait
// on the specialists they wait on, park while calls only wait on their
// user, commit the round once each call has its result, and once no round
// is open take the wakes queued (waiting for one while the finished turn
// waits on its jobs and specialists) and check how the turn goes on.
func (t *stepper) loop() request {
	rd := t.Round
	runs := rd.Next()
	switch {
	case rd == nil:
		return request{Kind: reqTake, Block: t.Finished && len(t.Jobs) > 0}
	case rd.Complete():
		return t.commit(tacklr.CommitIn{Round: rd}, commitRound)
	case len(runs) == 0 && rd.Waits():
		return request{Kind: reqTake, Block: true}
	case len(runs) == 0:
		t.Phase = phaseParked
		return t.endTurn()
	}
	for i := range runs {
		runs[i].Running, runs[i].AutoApprove = t.jobs(), t.AutoApprove
	}
	return request{Kind: reqTools, Calls: runs}
}

// check is how the turn goes on once no round is open: it commits the
// inbox, ends once the model finished and no job or specialist runs,
// waits on the ones that do, or asks the model for its next reply.
func (t *stepper) check() request {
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
func (t *stepper) commit(in tacklr.CommitIn, why commitFor) request {
	in.State, t.For = t.HostState, why
	return request{Kind: reqCommit, Commit: in}
}

// committed goes on after a commit, or fails the turn with its error.
func (t *stepper) committed(err error) request {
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
func (t *stepper) failed(err error) request {
	if errors.Is(err, context.Canceled) {
		return request{Kind: reqTake}
	}
	return t.fail(failure(err))
}

// fail ends the turn with f, which is its result. A cancel also cancels
// what the turn queued.
func (t *stepper) fail(f *session.Failure) request {
	t.Err, t.Result, t.Terminal = f, f.Text, Failed
	if f.Kind == session.FailCancelled {
		t.cancel()
	}
	t.emit(session.Event{Type: session.EventError, Content: f.Text, Failure: f})
	return t.endTurn()
}

// failure is err as the failure a turn ends with: its text, and the kind
// a client acts on: a cancel, or the class of the model's stop.
func failure(err error) *session.Failure {
	if errors.Is(err, context.Canceled) {
		return &session.Failure{Text: context.Canceled.Error(), Kind: session.FailCancelled}
	}
	return &session.Failure{Text: err.Error(), Kind: session.FailKind(model.StopClass(err))}
}

// cancel stops the session's jobs and specialists and drops what it
// queued for its turn: the inbox and the host state.
func (t *stepper) cancel() {
	t.cancelJobs()
	t.Inbox, t.HostState = nil, nil
}

// endTurn ends the turn's span and goes on between turns.
func (t *stepper) endTurn() request {
	if t.Terminal != "" {
		t.Phase = phaseIdle
	}
	t.outs = append(t.outs, output{EndTurn: t.outcome(), Err: t.Err})
	return t.between()
}

func (t *stepper) emit(ev session.Event) {
	t.outs = append(t.outs, output{Emit: &ev})
}

// record puts each call that ran back on the open round, raises the ask
// of each one that asks its user, records the specialists each one starts
// and the jobs it queued, which run already, and stops the ones it
// cancels.
func (t *stepper) record(calls []tacklr.Call) {
	for _, c := range calls {
		t.Round.Record(c.In, c.Out)
		if ask := c.Out.Ask; ask != nil {
			t.emit(session.Event{Type: session.EventAsk, Ask: ask})
		}
		for _, s := range c.Out.Starts {
			t.Jobs = append(t.Jobs, jobRef{ID: session.ID(s.ID), Name: s.Name, Kind: jobSpecialist})
			t.outs = append(t.outs, output{Start: &s})
		}
		for _, j := range c.Out.Queued {
			t.Jobs = append(t.Jobs, jobRef{ID: session.ID(j.ID), Name: j.Name, Kind: jobQueued, Call: &c.In.Tool})
		}
		for _, id := range c.Out.Cancels {
			if k := slices.IndexFunc(t.Jobs, func(j jobRef) bool { return j.ID == session.ID(id) }); k >= 0 {
				ref := t.Jobs[k]
				t.outs = append(t.outs, output{Cancel: &ref})
				t.Jobs = slices.Delete(t.Jobs, k, k+1)
			}
		}
	}
}

// jobEnded takes end, the end of a job or a specialist the session runs:
// the result of the call that waits on the specialist, or else an inbox
// message. One the session no longer runs is dropped.
func (t *stepper) jobEnded(end tacklr.JobEnd) {
	i := slices.IndexFunc(t.Jobs, func(j jobRef) bool { return string(j.ID) == end.ID })
	if i < 0 {
		return
	}
	t.Jobs = slices.Delete(t.Jobs, i, i+1)
	t.emit(session.Event{Type: session.EventDelivered, Job: end.ID, Content: end.Output})
	if t.Round.Deliver(end) {
		return
	}
	verb := "completed"
	if end.Failed {
		verb = "failed"
	}
	t.Inbox = append(t.Inbox, &message.Message{Role: message.RoleUser, Content: fmt.Sprintf("Job %s (%s) %s:\n%s", end.ID, end.Name, verb, end.Output)})
}

// cancelJobs stops every job and specialist the session runs and forgets
// them.
func (t *stepper) cancelJobs() {
	for _, j := range t.Jobs {
		t.outs = append(t.outs, output{Cancel: &j})
	}
	t.Jobs = nil
}

// steer queues a prompt onto the turn, with its mounts and state.
func (t *stepper) steer(p Prompt) {
	t.Inbox = append(t.Inbox, userMessage(p))
	t.Mounts = p.Auth.apply(t.Mounts)
	t.queueState(p.State)
}

// queueState adds host values for the next commit; a later value for a
// key wins.
func (t *stepper) queueState(hostState map[string]any) {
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
