package tacklr

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// RunContext is what a run of a tool's call (*CallContext) and a run of
// a job it queued (*JobContext) share: their side effects (SideEffect),
// the resources the session keeps open (Resource), the session, the
// turn's mounts and progress updates.
type RunContext interface {
	run() *runContext
}

// runContext is a RunContext: the run's context, which side effects run
// in; the session's id and its root's, whose credentials creds gives; the
// turn's mounts; the call's id and emit for its progress updates; the
// prefix of the stable keys of its side effects and the ids of its jobs
// ({session}/{call}, or a job's id); its side effects as the session's
// log holds them, and whether the run is a replay (ToolRunner.Replay),
// which runs none; with the keys this run used and the error that failed
// the run whatever its code returns.
//
// A run in an agent host (Serve) has hooks instead, its call stream to the
// engine, which owns its state, its side effects' records and its jobs:
// each of them is a hook there, for the job key of the call when the run
// is a job's.
type runContext struct {
	ctx       context.Context
	sessionID string
	root      string
	creds     credential.Credentials
	bindings  []mount.Binding
	callID    string
	emit      func(session.Event)
	scope     string
	resources *resources
	effects   Effects
	replay    bool
	hooks     *hookClient
	job       string

	mu    sync.Mutex
	used  map[string]bool
	fatal error
}

func (r *runContext) run() *runContext { return r }

// SessionID is the id of the session the run belongs to.
func (r *runContext) SessionID() string { return r.sessionID }

// RootID is the id of the root of the session's tree: the session whose
// credentials and workspace the run's session uses (a specialist's are
// its root's).
func (r *runContext) RootID() string { return r.root }

// Bindings are the turn's mounts: the user's folders the workspace
// mounts, which hold no secret. A run reads a folder's token in a side
// effect (Attempt.Credential). Each call gets its own copy.
func (r *runContext) Bindings() []mount.Binding {
	out := make([]mount.Binding, len(r.bindings))
	for i, b := range r.bindings {
		b.Params = maps.Clone(b.Params)
		out[i] = b
	}
	return out
}

// EmitUpdate sends a progress update of the call to the subscribers that
// listen now.
func (r *runContext) EmitUpdate(message string) {
	if r.hooks != nil {
		r.hooks.notify(r.ctx, r.job, agenthost.TypeUpdate, agenthost.Update{Message: message})
		return
	}
	r.emit(session.Event{Type: session.EventToolUpdate, Content: message, MessageID: r.callID})
}

// fail fails the run with err, unless it failed already, and returns err.
func (r *runContext) fail(err error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fatal == nil {
		r.fatal = err
	}
	return err
}

// failure is the error the run failed with, if any.
func (r *runContext) failure() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fatal
}

// result is how a run that returned out and err ended: with the error that
// failed it, whatever it returned, else as it returned.
func (r *runContext) result(out string, err error) (string, error) {
	if fatal := r.failure(); fatal != nil {
		return out, fatal
	}
	return out, err
}

// CallContext is what a tool call's tool gets for its run (RunContext),
// and the session's state, plan and jobs. Each call gets its own, so calls
// run at once without sharing state. A run reads its own writes first,
// then the session's State; it writes only here, and Commit applies the
// writes once the call's round commits.
type CallContext struct {
	runContext
	in          CallIn
	st          State
	specialists []string
	out         CallOut
	runs        map[string]JobRun
	// host is the call stream of an agent host tool's run once the agent host
	// ended it, which waits for the call's outcome to be logged.
	host *callStream
}

// view is the session's State as the run sees it: its own writes on top,
// as Commit will apply them.
func (cc *CallContext) view() State {
	cc.mu.Lock()
	w := cc.out.Writes
	cc.mu.Unlock()
	return cc.st.apply(w)
}

// Plan is a session's plan: its todos, in order, and the plan document
// they come from.
type Plan struct {
	Todos    []Todo
	Document string
}

// Plan is the session's plan as the call sees it: the committed plan, or
// the one the call's last SetPlan left. An agent host's call that cannot reach
// its engine reads none.
func (cc *CallContext) Plan() Plan {
	if cc.hooks != nil {
		var got agenthost.Plan
		_ = cc.hooks.request(cc.ctx, "", agenthost.TypePlanGet, struct{}{}, &got)
		return planOf(got)
	}
	v := cc.view()
	return Plan{Todos: v.Todos, Document: v.Document}
}

// todoStatuses are the statuses a todo may have.
var todoStatuses = []TodoStatus{TodoStatusPending, TodoStatusInProgress, TodoStatusCompleted}

// SetPlan records p as the plan the call leaves, which Commit makes the
// session's once the call is done, with effect on the context window once
// the call's round commits; the call's last SetPlan wins. A todo whose
// status is none of pending, in_progress and completed, and an effect that
// is none of PlanEffect's, fail with a correction; in an agent host, so does
// the error of its engine's hook.
func (cc *CallContext) SetPlan(p Plan, effect PlanEffect) error {
	if cc.hooks != nil {
		return cc.hooks.request(cc.ctx, "", agenthost.TypePlanSet, agenthost.PlanSet{Plan: wirePlan(p), Effect: effect.String()}, new(struct{}))
	}
	for _, t := range p.Todos {
		if !slices.Contains(todoStatuses, t.Status) {
			return Correctionf(ErrInvalid, "todo %q has status %q. Pass one of pending, in_progress, completed", t.Title, t.Status)
		}
	}
	if effect.String() == "" {
		return Correctionf(ErrInvalid, "plan effect %d is none of none, handoff, install", effect)
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.Plan = &planWrite{Todos: slices.Clone(p.Todos), Document: p.Document, Effect: effect}
	return nil
}

// ErrAsking is the error a tool returns once its call asked its user
// (CallContext.Ask): the call parks, and runs again from the top with the
// user's answer.
var ErrAsking = errors.New("tacklr: the call asks its user")

// Ask asks the call's user q. The first run of the call asks and returns
// ErrAsking, for the tool to return: the call parks, and once the user
// answered, it runs again from the top, where Ask returns the answer: a
// Choice of q's Choices, or the user's own Text. A question with no text,
// or with a choice that is empty or repeated, fails with a correction for
// the model. A run asks at most once: a second ask fails the call with
// ErrInvalid.
func (cc *CallContext) Ask(q session.QuestionAsk) (session.Answer, error) {
	if a := cc.in.Answer; a != nil && a.Option == "" {
		return *a, nil
	}
	var err error
	if cc.hooks != nil {
		err = cc.hooks.request(cc.ctx, "", agenthost.TypeAsk, agenthost.Question{Text: q.Text, Choices: q.Choices}, new(struct{}))
		if err == nil {
			cc.mu.Lock()
			cc.out.Ask = &session.Ask{Question: &q}
			cc.mu.Unlock()
		}
	} else {
		err = cc.ask(q)
	}
	return session.Answer{}, cmp.Or(err, ErrAsking)
}

// ask records q as the call's ask, which parks it once its tool returns.
// It fails as Ask does.
func (cc *CallContext) ask(q session.QuestionAsk) error {
	asked := &session.QuestionAsk{Text: strings.TrimSpace(q.Text)}
	if asked.Text == "" {
		return Correctionf(ErrInvalid, "question is required. Pass what to ask the user")
	}
	for _, c := range q.Choices {
		if c = strings.TrimSpace(c); c == "" || slices.Contains(asked.Choices, c) {
			return Correctionf(ErrInvalid, "choice %q is empty or repeated. Pass distinct, non-empty choices", c)
		}
		asked.Choices = append(asked.Choices, c)
	}
	cc.mu.Lock()
	twice := cc.out.Ask != nil
	if !twice {
		cc.out.Ask = &session.Ask{Question: asked}
	}
	cc.mu.Unlock()
	if twice {
		return cc.fail(fmt.Errorf("%w: call %s asked its user twice in one run. A call asks once per run", ErrInvalid, cc.callID))
	}
	return nil
}

// ended is how the call's run that returned out and err ended: with the
// error that failed it, whatever it returned (result); parked, with
// neither output nor error, once it asked its user and returned nil or
// ErrAsking; else as it returned.
func (cc *CallContext) ended(out string, err error) (string, error) {
	out, err = cc.result(out, err)
	cc.mu.Lock()
	asked := cc.out.Ask != nil
	cc.mu.Unlock()
	if asked && (err == nil || errors.Is(err, ErrAsking)) {
		return "", nil
	}
	return out, err
}

// StateGet reads key as the call sees it: its own write, else the
// committed value, as JSON gives it back. An agent host's call that cannot
// reach its engine reads nothing.
func (cc *CallContext) StateGet(key string) (any, bool) {
	var got agenthost.Value
	if cc.hooks != nil {
		_ = cc.hooks.request(cc.ctx, "", agenthost.TypeStateGet, agenthost.Key{Key: key}, &got)
	} else {
		got.Value, got.Found = cc.view().Values[key]
	}
	var v any
	_ = json.Unmarshal(got.Value, &v)
	return v, got.Found
}

// StateSet records a write of key on the run; Commit applies it. It fails
// for a value JSON cannot hold, and in an agent host with the error of its
// engine's hook.
func (cc *CallContext) StateSet(key string, value any) error {
	raw, err := json.Marshal(value)
	switch {
	case err != nil:
		return fmt.Errorf("state %q: %w", key, err)
	case cc.hooks != nil:
		return cc.hooks.request(cc.ctx, "", agenthost.TypeStateSet, agenthost.StateSet{Key: key, Value: raw}, new(struct{}))
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.State = append(cc.out.Writes.State, stateWrite{Key: key, Value: raw})
	return nil
}

// StateDelete records a delete of key on the run; Commit applies it.
func (cc *CallContext) StateDelete(key string) {
	if cc.hooks != nil {
		_ = cc.hooks.request(cc.ctx, "", agenthost.TypeStateDelete, agenthost.Key{Key: key}, new(struct{}))
		return
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.State = append(cc.out.Writes.State, stateWrite{Key: key, Deleted: true})
}

// rest is the ranked remainder of the last call of tool, as the call
// sees it.
func (cc *CallContext) rest(tool string) brain.Rest {
	return cc.view().Rests[tool]
}

func (cc *CallContext) setRest(tool string, rest brain.Rest) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.Rests = append(cc.out.Writes.Rests, restWrite{Key: tool, Rest: rest})
}

// changePlan applies a plan tool's change to the plan the call sees, and
// leaves the plan it makes, with the window effect it asks for (SetPlan).
func (cc *CallContext) changePlan(change planChange) (string, error) {
	p := cc.Plan()
	todos, doc, effect, out, err := change(slices.Clone(p.Todos), p.Document)
	if err == nil {
		err = cc.SetPlan(Plan{Todos: todos, Document: doc}, effect)
	}
	return out, err
}

// Spawn is a specialist a call starts as a child session of its session
// (CallContext.Spawn): the specialist's name and its task. With Block the
// call waits for it, and its output is the call's result; with Fork it
// starts from a copy of the session's context window and user state, else
// from its task alone.
type Spawn struct {
	Specialist string
	Task       string
	Block      bool
	Fork       bool
}

// Spawn starts the specialist s names on its task, once the call is done.
// The child's id, {session}/j/{name}/{unique}, is made once and logged
// with the call's outcome. With s.Block the call waits for the child, and
// the child's output is its result, whatever the tool returns, without its
// tool running again; otherwise the output arrives later as a message to
// the session. A specialist the session may not start, and an empty task,
// fail with a correction for the model.
func (cc *CallContext) Spawn(s Spawn) (Job, error) {
	if cc.hooks != nil {
		var got agenthost.Child
		err := cc.hooks.request(cc.ctx, "", agenthost.TypeChildrenSpawn, agenthost.Spawn{Specialist: s.Specialist, Task: s.Task, Block: s.Block, Fork: s.Fork}, &got)
		return Job(got), err
	}
	name, task := strings.TrimSpace(s.Specialist), strings.TrimSpace(s.Task)
	switch {
	case !slices.Contains(cc.specialists, name):
		return Job{}, Correctionf(ErrNotFound, "%q is not a registered specialist. Pass a name from the available specialists", name)
	case task == "":
		return Job{}, Correctionf(ErrInvalid, "a task is required. Describe the specialist's goal and constraints")
	}
	j := Job{ID: fmt.Sprintf("%s/j/%s/%s", cc.sessionID, name, uuid.NewString()), Name: name}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Starts = append(cc.out.Starts, JobStart{ID: j.ID, Name: name, Task: task, Fork: s.Fork})
	if s.Block {
		cc.out.Await = j.ID
	}
	return j, nil
}

// Children are the session's running jobs and specialists as of the call's
// round. An agent host's call that cannot reach its engine reads none.
func (cc *CallContext) Children() []Job {
	if cc.hooks != nil {
		var got agenthost.Children
		_ = cc.hooks.request(cc.ctx, "", agenthost.TypeChildrenList, struct{}{}, &got)
		jobs := make([]Job, len(got.Running))
		for i, c := range got.Running {
			jobs[i] = Job(c)
		}
		return jobs
	}
	return slices.Clone(cc.in.Running)
}

// CancelChild stops the running job or specialist id of the session, and
// drops it from the children, once the call is done. An id that is none
// of Children's fails with a correction for the model.
func (cc *CallContext) CancelChild(id string) error {
	if cc.hooks != nil {
		return cc.hooks.request(cc.ctx, "", agenthost.TypeChildrenCancel, agenthost.ChildID{ID: id}, new(struct{}))
	}
	if !slices.ContainsFunc(cc.in.Running, func(j Job) bool { return j.ID == id }) {
		return Correctionf(ErrNotFound, "%q is none of the session's jobs or specialists. Call list_children and pass an id from that list", id)
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Cancels = append(cc.out.Cancels, id)
	return nil
}

// JobContext is what a queued job's run gets (RunContext): its side
// effects are the job's own, apart from its call's.
type JobContext struct {
	runContext
}

// JobRun is the run of a job a call queued (CallContext.Queue), as the
// runtime runs it in the background: on ctx, with the job's side effects
// as the session's log holds them, and emit for its progress updates. It
// ends the job with end, which logs the job's output or why it failed, and
// returns end's error. It fails with registry.ErrLost, without ending the
// job, when the job's agent host stream was lost: the job runs again from its
// call (ToolRunner.Replay).
type JobRun func(ctx context.Context, effects Effects, emit func(session.Event), end func(output string, err error) error) error

// Logged is what a run of a call leaves once the runtime logged its
// outcome (ok), or will not log it: the runs of the jobs the outcome
// queued, by id, for the runtime to start; none when !ok. The runtime
// calls it once for each run.
type Logged func(ok bool) map[string]JobRun

// noJobs is the Logged of a run that queued nothing.
func noJobs(bool) map[string]JobRun { return nil }

// logged is the Logged of the run whose outcome queued queued: an agent host
// tool's call stream answers its end with them (or is reset), and their
// runs are the ones the run queued.
func (cc *CallContext) logged(queued []Job) Logged {
	return func(ok bool) map[string]JobRun {
		if cc.host != nil {
			cc.host.logged(ok, queued)
		}
		if !ok {
			return nil
		}
		runs := make(map[string]JobRun, len(queued))
		for _, j := range queued {
			runs[j.ID] = cc.runs[j.ID]
		}
		return runs
	}
}

// Queue queues fn as the job key of the call: a long-running side effect
// that runs in the background, and returns its id at once, for the tool to
// return to the model, which goes on with its next reply. The job starts
// once the call's result is logged, with it; its end (fn's output, or its
// error) is logged as a side effect of the call and arrives as a message
// to the session, whose turn waits for it. list_children lists it and
// cancel_child stops it.
//
// key names the job in its call, as a side effect's key does (a key used
// twice fails the call). fn gets a JobContext, whose side effects
// (SideEffect) are the job's: a restart that stopped the job runs the
// call's tool again from its logged arguments, on the same rule as a side
// effect's rerun: its side effects return their records, its result is
// dropped, and the Queue of key gives back fn, which runs again with the
// job's finished side effects returning their records. A job that ended
// returns its id without running. A job whose key the tool's rerun does
// not queue again fails, so a tool queues each of its jobs on every run.
// A job whose side effect ends with credentials that lapsed (SideEffect)
// waits, as a call does, until the host renews them, then runs again.
func (cc *CallContext) Queue(key string, fn func(ctx context.Context, jc *JobContext) (string, error)) (Job, error) {
	if cc.hooks != nil {
		return cc.hooks.queue(cc, key, fn)
	}
	base := &cc.runContext
	j, _, err := cc.queue(key, func(id string) JobRun {
		return func(ctx context.Context, effects Effects, emit func(session.Event), end func(string, error) error) error {
			jc := &JobContext{runContext{ctx: ctx, sessionID: base.sessionID, root: base.root, creds: base.creds, bindings: base.bindings, callID: base.callID, emit: emit, scope: id, resources: base.resources, effects: effects}}
			return end(jc.result(fn(ctx, jc)))
		}
	})
	return j, err
}

// queue queues the job key of the call, whose run run gives by the job's
// id, sharing the key space of the call's side effects (beginEffect): the
// job, and whether it ended already, which a rerun of the call gives it
// without queueing it again.
func (cc *CallContext) queue(key string, run func(id string) JobRun) (Job, bool, error) {
	j := Job{ID: cc.scope + "/" + key, Name: key}
	rec, err := cc.beginEffect(key)
	if err != nil || rec.Value != nil || rec.Err != nil {
		return j, err == nil, err
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Queued = append(cc.out.Queued, j)
	if cc.runs == nil {
		cc.runs = map[string]JobRun{}
	}
	cc.runs[j.ID] = run(j.ID)
	return j, false, nil
}
