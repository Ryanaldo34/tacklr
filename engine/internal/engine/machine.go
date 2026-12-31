package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/engine/internal/model"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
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
	// phaseInterrupted is a session whose turn the user interrupted: a
	// prompt resumes it, steered by the prompt.
	phaseInterrupted phase = "interrupted"
	// phaseClosed is a session that was closed: it takes no more turns.
	phaseClosed phase = "closed"
)

// requestKind is the kind of step a session asks for next.
type requestKind string

const (
	// reqTake takes wakes from the mailbox, in Seq order: between turns
	// the oldest one; while a turn runs every one up to its first that
	// interrupts.
	// With Block, a run that finds none suspends.
	reqTake requestKind = "take"
	// reqCommit commits a round or prompts into the window.
	reqCommit requestKind = "commit"
	// reqInfer asks the model for a reply.
	reqInfer requestKind = "infer"
	// reqTools runs calls: their outcomes are the result.
	reqTools requestKind = "tools"
	// reqForget erases the messages a closed session kept in the brain,
	// under the scope its last turn logged, before its close is told.
	reqForget requestKind = "forget"
)

// request is the step a session asks for, whose result is its next input.
type request struct {
	Kind   requestKind `json:"kind"`
	Block  bool        `json:"block,omitempty"`
	Commit commitIn    `json:"commit,omitzero"`
	Calls  []callIn    `json:"calls,omitempty"`
}

// brainWrite is a write a step asks of the agent's brain: a record to
// keep. The runner carries a step's brain writes out once its entry is
// logged, and again after a crash until the next entry: each is
// idempotent.
type brainWrite struct {
	Keep *keep `json:"keep,omitempty"`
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
	Start    *jobStart
	Cancel   *jobRef
	Deliver  *jobEnd
	Children *wake
	Root     *wake
}

// input is the result of the step a session asked for: a step's result
// and error; a take has none. A Tools step's calls are those that ran;
// Err is why the others did not. Scoped says the step asked the turn's
// knowledge scope.
type input struct {
	Round  *round
	Calls  []roundCall
	Err    error
	Scoped bool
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
	Auth  session.AuthContext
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
	Round *round `json:"round,omitempty"`
	// Finished says the model ended the running turn, which waits on its
	// jobs.
	Finished bool `json:"finished,omitempty"`
	// Expired is the user credentials the turn waits for in
	// phaseExpired.
	Expired *fault.Expired `json:"expired,omitempty"`
	// Redo is the commit or model step whose harness lapsed, which the
	// turn runs again once its credentials are renewed.
	Redo *request `json:"redo,omitempty"`
	// AskScope says the turn's next step asks its knowledge scope: the
	// first step of each turn does.
	AskScope bool `json:"askScope,omitempty"`
	// MCP are the session's own MCP servers: its creator's, or the last
	// prompt's that named some.
	MCP []session.MCPServer `json:"mcp,omitempty"`
	// AutoApprove is the session's auto-approve, which each call it runs
	// gets (callIn.AutoApprove).
	AutoApprove bool `json:"autoApprove,omitempty"`

	// Result is how the last turn ended: its answer, or its failure's
	// text.
	Result   string           `json:"result,omitempty"`
	Terminal session.State    `json:"terminal,omitempty"`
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
// or has one in its mailbox. Clients no longer find it.
func (t *sessionState) closed() bool {
	return t.Phase == phaseClosed || slices.ContainsFunc(t.Mail, func(q queued) bool { return q.Wake.Kind == wakeClose })
}

// admit reports whether the session, which took prompts prompts and the
// commands took, takes w into its mailbox. A wake of a command the
// session took is that command delivered again, and it does not take it:
// a wake of a Command it took, a prompt whose Number it took, an
// interrupt of an earlier prompt's turn, a resume of a call already
// answered, and any wake once the session was delivered a close. A wake
// to a session that ended is not found, except a close; a prompt past the
// next is a *PromptError; a resume's answer must answer an ask the
// session's turn waits on (round.asked): it fails with fault.ErrInvalid.
func (t *sessionState) admit(prompts int, took map[string]bool, w wake) (bool, error) {
	n, prompt := w.Prompt.Number, w.Kind == wakePrompt
	switch {
	case t.closed(),
		took[w.Command],
		prompt && n != 0 && n <= prompts,
		w.Kind == wakeInterrupt && w.Interrupt.Prompt != 0 && w.Interrupt.Prompt < prompts,
		w.Kind == wakeResume && t.Round.answered(w.Resume.CallID):
		return false, nil
	case t.Ended && w.Kind != wakeClose:
		return false, fmt.Errorf("%w: session %s ended", ledger.ErrNotFound, t.SessionID)
	case prompt && n > prompts+1:
		return false, &PromptError{ID: t.SessionID, Number: n, Took: prompts}
	case w.Kind == wakeResume && w.Resume.CallID != "":
		if _, err := t.Round.asked(w.Resume.CallID, w.Resume.Answer); err != nil {
			return false, err
		}
	}
	return true, nil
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
// restart (harness.replay); its Name is its key. Expired is the
// credentials a job waits for once they lapsed in it.
type jobRef struct {
	ID      session.ID        `json:"id"`
	Name    string            `json:"name"`
	Kind    jobKind           `json:"kind"`
	Call    *message.ToolCall `json:"call,omitempty"`
	Expired *fault.Expired    `json:"expired,omitempty"`
}

// status is the session's status as the state holds it.
func (t *sessionState) status() session.Status {
	st := session.Status{
		ID:          t.SessionID,
		Parent:      t.Parent,
		Specialist:  t.Specialist,
		State:       session.Running,
		Result:      t.Result,
		Asks:        t.Round.asks(),
		Expired:     t.expired(),
		Interrupted: t.Phase == phaseInterrupted,
		AutoApprove: t.AutoApprove,
	}
	if t.Terminal != "" {
		st.State = t.Terminal
	}
	return st
}

// expired is the credentials the session waits for: its turn's, and its
// jobs', each once; nil when it waits for none.
func (t *sessionState) expired() []string {
	var out []string
	if t.Phase == phaseExpired {
		out = append(out, t.Expired.Credentials...)
	}
	for _, j := range t.Jobs {
		if j.Expired != nil {
			out = append(out, j.Expired.Credentials...)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// outcome is how the last turn ended, for its span: parked, waiting for
// credentials, interrupted, cancelled (a close cancels it), failed, or ok.
func (t *sessionState) outcome() string {
	switch {
	case t.Phase == phaseParked:
		return telemetry.OutcomeParked
	case t.Phase == phaseExpired:
		return telemetry.OutcomeExpired
	case t.Phase == phaseInterrupted:
		return telemetry.OutcomeInterrupted
	case t.Phase == phaseClosed || t.Err != nil && t.Err.Kind == session.FailCancelled:
		return telemetry.OutcomeCancelled
	case t.Terminal == session.Failed:
		return telemetry.OutcomeError
	}
	return telemetry.OutcomeOK
}

// jobs are the running jobs and specialists, in start order.
func (t *sessionState) jobs() []hostapi.Job {
	out := make([]hostapi.Job, len(t.Jobs))
	for i, j := range t.Jobs {
		out[i] = hostapi.Job{ID: string(j.ID), Name: j.Name}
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
	if in.Scoped {
		t.AskScope = false
	}
	if t.Next.Kind == reqTools {
		t.record(in.Calls)
	}
	exp, lapsed := errors.AsType[*fault.Expired](in.Err)
	switch {
	case lapsed && t.Next.Kind != reqTools:
		redo := t.Next
		t.Redo = &redo
		return t.lapse(exp)
	case lapsed:
		return t.lapse(exp)
	case t.Next.Kind == reqCommit:
		return t.committed(in.Err)
	case t.Next.Kind == reqForget:
		t.emit(session.Event{Type: session.EventClosed})
		return t.between()
	case t.Next.Kind == reqTake:
	case in.Err != nil:
		return t.failed(in.Err)
	case t.Next.Kind == reqInfer:
		t.Round = in.Round
		return t.loop()
	default:
		return t.loop()
	}
	n := len(t.Mail)
	switch i := slices.IndexFunc(t.Mail, func(q queued) bool { return q.Wake.interrupts() }); {
	case t.Phase != phaseRunning:
		n = min(n, 1)
	case i >= 0:
		n = i + 1
	}
	taken := t.Mail[:n:n]
	if t.Mail = t.Mail[n:]; n > 0 {
		t.TakenThrough = taken[n-1].Seq
	}
	var next request
	for _, q := range taken {
		next = t.apply(q.Wake)
	}
	switch {
	case next.Kind != "":
		return next
	case t.Round != nil:
		return t.loop()
	}
	return t.check()
}

// between is the session between its turns: it ends once it is closed,
// or once its task's turn ended, stopping its jobs and specialists, and an
// ended specialist's session tells its parent how it ended. Else it waits
// for a wake.
func (t *stepper) between() request {
	if !t.Ended && (t.Phase == phaseClosed || t.Task && t.Terminal != "") {
		t.cancelJobs()
		t.Ended = true
		t.emit(session.Event{Type: session.EventEnded})
		if t.Task {
			end := jobEnd{Job: hostapi.Job{ID: string(t.SessionID), Name: t.Specialist}, Output: t.Result, Failed: t.Terminal == session.Failed}
			t.outs = append(t.outs, output{Deliver: &end})
		}
	}
	return request{Kind: reqTake, Block: true}
}

// apply is what a wake does, by the session's phase: the one place that
// decides it. A wake that interrupts (wake.interrupts) stopped the step
// that ran, whose calls ended interrupted; one that stops jobs
// (wake.stopsJobs) stops the session's jobs and specialists first.
//
//   - A job's or a specialist's end is its waiting call's result or,
//     for one no call waits on, an inbox message.
//   - A cancel fails the turn as cancelled, in any phase but between
//     turns, and drops what was queued for it.
//   - A plain interrupt parks the running turn as interrupted; a turn
//     that does not run has nothing to stop.
//   - A prompt sets the session's auto-approve when it brings one. It
//     starts a turn between turns, resumes an interrupted one, and
//     steers a running one. It steers a parked turn, or one that waits
//     for credentials, too, unless it interrupts: then the calls the
//     turn waits on end interrupted, and the turn runs on with it.
//   - A resume gives its answer to the call that asks for it, and runs a
//     parked or interrupted turn on with it; its mounts and state apply
//     in any phase.
//   - A job's lapse makes the job wait for its credentials.
//   - A prompt, a resume, and the host's renewal of what a waiting turn's
//     step or a job stopped on run that step or job again (renews), and
//     renew the rest of the session's tree (renewTree).
//   - A close closes the session at once, ends its running turn, and
//     cleans up after it.
//   - An ended session takes only a close, and a closed one nothing.
func (t *stepper) apply(w wake) request {
	if t.Phase == phaseClosed || t.Ended && w.Kind != wakeClose {
		return t.between()
	}
	names := w.Renewed
	if w.Kind != wakeRenewed && t.Phase == phaseExpired && renews(w, t.Expired) {
		names = slices.Clone(t.Expired.Credentials)
	}
	for i, j := range t.Jobs {
		if j.Expired != nil && renews(w, j.Expired) {
			t.Jobs[i].Expired = nil
			if w.Kind != wakeRenewed {
				names = append(names, j.Expired.Credentials...)
			}
		}
	}
	if w.Kind == wakeRenewed || len(names) > 0 {
		t.emit(session.Event{Type: session.EventRenewed})
		t.renewTree(w, names)
	}
	if w.stopsJobs() {
		t.cancelJobs()
	}
	switch w.Kind {
	case wakeJob:
		t.jobEnded(w.Job)
	case wakeInterrupt:
		switch {
		case w.Interrupt.Cancel:
			t.emit(session.Event{Type: session.EventCancelled})
			if t.Phase != phaseIdle {
				return t.fail(failure(context.Canceled))
			}
		case t.Phase == phaseRunning:
			t.Phase = phaseInterrupted
			t.emit(session.Event{Type: session.EventInterrupted})
			return t.endTurn()
		}
	case wakeLapsed:
		if i := slices.IndexFunc(t.Jobs, func(j jobRef) bool { return string(j.ID) == w.Job.ID }); i >= 0 {
			t.Jobs[i].Expired = w.Expired
			t.emit(session.Event{Type: session.EventExpired, Expired: w.Expired.Credentials})
		}
	case wakePrompt:
		p := w.Prompt
		if p.AutoApprove != nil {
			t.AutoApprove = *p.AutoApprove
		}
		if p.MCPServers != nil {
			t.MCP = p.MCPServers
		}
		start := starting{Kind: wakePrompt, User: userMessage(p), Auth: p.Auth, State: p.State, Link: w.Trace}
		switch {
		case t.Phase == phaseIdle:
			t.Trace, start.Link = w.Trace, nil
			return t.begin(start)
		case t.Phase == phaseInterrupted || p.Interrupt && t.Phase != phaseRunning && t.Redo == nil:
			t.Expired = nil
			return t.begin(start)
		}
		t.steer(p)
	case wakeResume:
		r := w.Resume
		if err := t.Round.answer(r.CallID, r.Answer); err == nil && (t.Phase == phaseParked || t.Phase == phaseInterrupted) {
			return t.begin(starting{Kind: wakeResume, Auth: r.Auth, State: r.State, Link: w.Trace})
		}
		t.Mounts = applyAuth(r.Auth, t.Mounts)
		t.queueState(r.State)
	case wakeClose:
		running := t.Phase == phaseRunning
		t.Phase = phaseClosed
		t.outs = append(t.outs, output{Children: &wake{Kind: wakeClose}})
		if running {
			t.outs = append(t.outs, output{EndTurn: t.outcome(), Err: t.Err})
		}
		return request{Kind: reqForget}
	}
	switch {
	case t.Phase == phaseExpired && renews(w, t.Expired):
		return t.renew(w)
	case t.Phase == phaseRunning:
		return request{}
	}
	return t.between()
}

// renewTree renews names, the credentials w renewed, in the rest of the
// session's tree: the host's renewal goes on down to the session's
// children; a prompt or a resume, which renewed the ones the session
// waited for, renews them in the whole tree from its root, which sends it
// down.
func (t *stepper) renewTree(w wake, names []string) {
	r := &wake{Kind: wakeRenewed, Renewed: names, Trace: w.Trace}
	if w.Kind == wakeRenewed || t.Parent == "" {
		t.outs = append(t.outs, output{Children: r})
		return
	}
	t.outs = append(t.outs, output{Root: r})
}

// lapse makes the turn wait for exp, the user credentials that lapsed in
// a call: the call has no result, so it runs again once they are renewed.
// The turn's span ends, and the subscribers get what expired. An expiry
// that names no credential is no wait: it fails the step (failed).
func (t *stepper) lapse(exp *fault.Expired) request {
	t.Expired, t.Phase = exp, phaseExpired
	t.emit(session.Event{Type: session.EventExpired, Expired: exp.Credentials})
	return t.endTurn()
}

// renew runs the turn on after w renewed what it waited for: a new span
// of the turn starts, linked to w's request, and the step whose harness
// lapsed runs again, a commit with the host values queued since, or the
// round's calls that may run now run.
func (t *stepper) renew(w wake) request {
	t.Phase, t.Expired = phaseRunning, nil
	t.outs = append(t.outs, output{Begin: &starting{Kind: w.Kind, Link: w.Trace}})
	redo := t.Redo
	switch t.Redo = nil; {
	case redo == nil:
		return t.loop()
	case redo.Kind == reqCommit:
		return t.commit(redo.Commit, t.For)
	}
	return *redo
}

// renews reports whether w ends a wait for exp: any prompt or resume, and
// the host's renewal of one of exp's credentials.
func renews(w wake, exp *fault.Expired) bool {
	return w.Kind == wakePrompt || w.Kind == wakeResume ||
		w.Kind == wakeRenewed && slices.ContainsFunc(w.Renewed, func(name string) bool { return slices.Contains(exp.Credentials, name) })
}

// begin starts the turn s: its span begins, its first step asks its
// knowledge scope, and it commits what it brings and runs the turn's
// loop.
func (t *stepper) begin(s starting) request {
	t.outs = append(t.outs, output{Begin: &s})
	t.AskScope = true
	t.queueState(s.State)
	t.Mounts = applyAuth(s.Auth, t.Mounts)
	t.Terminal, t.Err, t.Result, t.Finished = "", nil, "", false
	t.Phase = phaseRunning
	var first commitIn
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
	runs := rd.next()
	switch {
	case rd == nil:
		return request{Kind: reqTake, Block: t.Finished && len(t.Jobs) > 0}
	case rd.complete():
		return t.commit(commitIn{Round: rd}, commitRound)
	case len(runs) == 0 && rd.waits():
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
		return t.commit(commitIn{Users: users}, commitInbox)
	case t.Finished && len(t.Jobs) == 0:
		t.Terminal = session.Complete
		t.emit(session.Event{Type: session.EventComplete})
		return t.endTurn()
	case t.Finished:
		return t.loop()
	}
	return request{Kind: reqInfer}
}

// commit asks to commit in, with the host values not committed yet.
func (t *stepper) commit(in commitIn, why commitFor) request {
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

// failed fails the turn with the error a step ended with. A step the
// user interrupted ends with errInterrupted: the turn takes its
// wakes, and the one that interrupted decides how it goes on.
func (t *stepper) failed(err error) request {
	if errors.Is(err, errInterrupted) {
		return request{Kind: reqTake}
	}
	return t.fail(failure(err))
}

// fail ends the turn with f, which is its result. A cancel also drops
// what was queued for the turn: the inbox and the host state.
func (t *stepper) fail(f *session.Failure) request {
	t.Err, t.Result, t.Terminal = f, f.Text, session.Failed
	if f.Kind == session.FailCancelled {
		t.Inbox, t.HostState = nil, nil
	}
	t.emit(session.Event{Type: session.EventError, Content: f.Text, Failure: f})
	return t.endTurn()
}

// failure is err as the failure a turn ends with: its text, and the kind
// a client acts on: a cancel, an agent or specialist its agent host does
// not have, or the class of the model's stop.
func failure(err error) *session.Failure {
	switch {
	case errors.Is(err, context.Canceled):
		return &session.Failure{Text: context.Canceled.Error(), Kind: session.FailCancelled}
	case errors.Is(err, fault.ErrNotFound):
		return &session.Failure{Text: err.Error(), Kind: session.FailNotFound}
	}
	return &session.Failure{Text: err.Error(), Kind: session.FailKind(model.StopClass(err))}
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
func (t *stepper) record(calls []roundCall) {
	for _, c := range calls {
		t.Round.record(c.In, c.Out)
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
func (t *stepper) jobEnded(end jobEnd) {
	i := slices.IndexFunc(t.Jobs, func(j jobRef) bool { return string(j.ID) == end.ID })
	if i < 0 {
		return
	}
	t.Jobs = slices.Delete(t.Jobs, i, i+1)
	t.emit(session.Event{Type: session.EventDelivered, Job: end.ID, Content: end.Output})
	if t.Round.deliver(end) {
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
func (t *stepper) steer(p session.Prompt) {
	t.Inbox = append(t.Inbox, userMessage(p))
	t.Mounts = applyAuth(p.Auth, t.Mounts)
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
func userMessage(p session.Prompt) *message.Message {
	if p.UserMessage != nil {
		return p.UserMessage
	}
	return &message.Message{Role: message.RoleUser, Content: p.Text}
}

// applyAuth is mounts, a session's folders by alias, with a's drops, then
// its bindings; mounts is not modified. A binding with no alias is
// ignored.
func applyAuth(a session.AuthContext, mounts []mount.Binding) []mount.Binding {
	out := slices.DeleteFunc(slices.Clone(mounts), func(b mount.Binding) bool {
		return slices.Contains(a.Drop, b.Alias()) || slices.Contains(a.Drop, b.Provider)
	})
	for _, b := range a.Bindings {
		alias := b.Alias()
		if alias == "" {
			continue
		}
		if i := slices.IndexFunc(out, func(m mount.Binding) bool { return m.Alias() == alias }); i >= 0 {
			out[i] = b
		} else {
			out = append(out, b)
		}
	}
	return out
}
