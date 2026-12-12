package tacklr

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"sync"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// RunContext is what a run of a tool's call (*CallContext) and a run of
// a job it queued (*JobContext) share: their side effects (SideEffect),
// the session, the turn's mounts, progress updates, and the session's
// knowledge and sandbox.
type RunContext interface {
	run() *runContext
}

// runContext is a RunContext: the run's context, which side effects run
// in; the session's id and its root's, whose credentials creds gives; the
// turn's mounts; the call's id; its call stream to the engine, which owns
// its state, its side effects' records and its jobs, each of them a hook
// there, for the job key of the call when the run is a job's; and the
// error that failed the run whatever its code returns.
type runContext struct {
	ctx       context.Context
	sessionID string
	root      string
	creds     credential.Credentials
	bindings  []mount.Binding
	callID    string
	hooks     *hookClient
	job       string

	mu    sync.Mutex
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
	r.hooks.notify(r.ctx, r.job, agenthost.TypeUpdate, agenthost.Update{Message: message})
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

// result is how a run that returned out and err ended: with the error that
// failed it, whatever it returned, else as it returned.
func (r *runContext) result(out string, err error) (string, error) {
	r.mu.Lock()
	fatal := r.fatal
	r.mu.Unlock()
	if fatal != nil {
		return out, fatal
	}
	return out, err
}

// CallContext is what a tool call's tool gets for its run (RunContext),
// and the session's state, plan and children, through its engine. Each
// call gets its own, so calls run at once without sharing state. A run
// reads its own writes first, then the session's state; the engine
// applies its writes once the call's round commits, and keeps none of a
// call that fails.
type CallContext struct {
	runContext
	// answer is the user's answer to the question the call asked, when it
	// runs again with it.
	answer *session.Answer
	asked  bool
}

// Plan is a session's plan: its todos, in order, and the plan document
// they come from.
type Plan struct {
	Todos    []Todo
	Document string
}

// Plan is the session's plan as the call sees it: the committed plan, or
// the one the call's last SetPlan left. A call that cannot reach its
// engine reads none.
func (cc *CallContext) Plan() Plan {
	var got agenthost.Plan
	_ = cc.hooks.request(cc.ctx, "", agenthost.TypePlanGet, struct{}{}, &got)
	return planOf(got)
}

// PlanEffect is what a call's plan write (CallContext.SetPlan) does to the
// context window once the call's round commits.
type PlanEffect int

const (
	// PlanEffectNone leaves the window as it is.
	PlanEffectNone PlanEffect = iota
	// PlanEffectHandoff rebuilds the window for the next open todos.
	PlanEffectHandoff
	// PlanEffectInstall sets the window to its first user message and the
	// plan document.
	PlanEffectInstall
)

// planEffects are the effects' names on the agent host link.
var planEffects = [...]string{PlanEffectNone: agenthost.EffectNone, PlanEffectHandoff: agenthost.EffectHandoff, PlanEffectInstall: agenthost.EffectInstall}

// String is the effect's name: none, handoff or install; its number for
// a value that is none of the effects.
func (e PlanEffect) String() string {
	if e < 0 || int(e) >= len(planEffects) {
		return strconv.Itoa(int(e))
	}
	return planEffects[e]
}

// SetPlan records p as the plan the call leaves, which the engine makes
// the session's once the call is done, with effect on the context window
// once the call's round commits; the call's last SetPlan wins. A todo
// whose status is none of pending, in_progress and completed, and an
// effect that is none of PlanEffect's, fail with a correction, as does
// any other error the engine answers.
func (cc *CallContext) SetPlan(p Plan, effect PlanEffect) error {
	return cc.hooks.request(cc.ctx, "", agenthost.TypePlanSet, agenthost.PlanSet{Plan: wirePlan(p), Effect: effect.String()}, new(struct{}))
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
	if a := cc.answer; a != nil {
		return *a, nil
	}
	err := cc.hooks.request(cc.ctx, "", agenthost.TypeAsk, agenthost.Question{Text: q.Text, Choices: q.Choices}, new(struct{}))
	if err == nil {
		cc.mu.Lock()
		cc.asked = true
		cc.mu.Unlock()
	}
	return session.Answer{}, cmp.Or(err, ErrAsking)
}

// ended is how the call's run that returned out and err ended: with the
// error that failed it, whatever it returned (result); parked, with
// neither output nor error, once it asked its user and returned nil or
// ErrAsking; else as it returned.
func (cc *CallContext) ended(out string, err error) (string, error) {
	out, err = cc.result(out, err)
	cc.mu.Lock()
	asked := cc.asked
	cc.mu.Unlock()
	if asked && (err == nil || errors.Is(err, ErrAsking)) {
		return "", nil
	}
	return out, err
}

// StateGet reads key as the call sees it: its own write, else the
// committed value, as JSON gives it back. A call that cannot reach its
// engine reads nothing.
func (cc *CallContext) StateGet(key string) (any, bool) {
	var got agenthost.Value
	_ = cc.hooks.request(cc.ctx, "", agenthost.TypeStateGet, agenthost.Key{Key: key}, &got)
	var v any
	_ = json.Unmarshal(got.Value, &v)
	return v, got.Found
}

// StateSet records a write of key on the run; the engine applies it once
// the call's round commits. It fails for a value JSON cannot hold, and
// with the error the engine answers.
func (cc *CallContext) StateSet(key string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("state %q: %w", key, err)
	}
	return cc.hooks.request(cc.ctx, "", agenthost.TypeStateSet, agenthost.StateSet{Key: key, Value: raw}, new(struct{}))
}

// StateDelete records a delete of key on the run; the engine applies it
// once the call's round commits.
func (cc *CallContext) StateDelete(key string) {
	_ = cc.hooks.request(cc.ctx, "", agenthost.TypeStateDelete, agenthost.Key{Key: key}, new(struct{}))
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

// Job is one running child of the session: a job a call queued
// (CallContext.Queue), Name its key, or a specialist it started, Name the
// specialist's.
type Job struct {
	ID   string
	Name string
}

// Spawn starts the specialist s names on its task, once the call is done.
// The child's id, {session}/j/{name}/{unique}, is made once and logged
// with the call's outcome. With s.Block the call waits for the child, and
// the child's output is its result, whatever the tool returns, without its
// tool running again; otherwise the output arrives later as a message to
// the session. A specialist the session may not start, and an empty task,
// fail with a correction for the model.
func (cc *CallContext) Spawn(s Spawn) (Job, error) {
	var got agenthost.Child
	err := cc.hooks.request(cc.ctx, "", agenthost.TypeChildrenSpawn, agenthost.Spawn{Specialist: s.Specialist, Task: s.Task, Block: s.Block, Fork: s.Fork}, &got)
	return Job(got), err
}

// Children are the session's running jobs and specialists as of the call's
// round. A call that cannot reach its engine reads none.
func (cc *CallContext) Children() []Job {
	var got agenthost.Children
	_ = cc.hooks.request(cc.ctx, "", agenthost.TypeChildrenList, struct{}{}, &got)
	jobs := make([]Job, len(got.Running))
	for i, c := range got.Running {
		jobs[i] = Job(c)
	}
	return jobs
}

// CancelChild stops the running job or specialist id of the session, and
// drops it from the children, once the call is done. An id that is none
// of Children's fails with a correction for the model.
func (cc *CallContext) CancelChild(id string) error {
	return cc.hooks.request(cc.ctx, "", agenthost.TypeChildrenCancel, agenthost.ChildID{ID: id}, new(struct{}))
}

// JobContext is what a queued job's run gets (RunContext): its side
// effects are the job's own, apart from its call's.
type JobContext struct {
	runContext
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
// waits, as a call does, until an app renews them (Client.Renewed),
// then runs again.
func (cc *CallContext) Queue(key string, fn func(ctx context.Context, jc *JobContext) (string, error)) (Job, error) {
	return cc.hooks.queue(cc, key, fn)
}
