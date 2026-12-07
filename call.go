package tacklr

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/wire/bundle"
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
// A run in a bundle (Serve) has hooks instead, its call stream to the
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
		r.hooks.notify(r.ctx, r.job, bundle.TypeUpdate, bundle.Update{Message: message})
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
	// bundle is the call stream of a bundle tool's run once the bundle
	// ended it, which waits for the call's outcome to be logged.
	bundle *callStream
}

// view is the session's State as the run sees it: its own writes on top,
// as Commit will apply them.
func (cc *CallContext) view() State {
	cc.mu.Lock()
	w := cc.out.Writes
	cc.mu.Unlock()
	return cc.st.apply(w)
}

// Plan is the session's plan as the call sees it: the committed todos with
// this run's own plan changes on top.
func (cc *CallContext) Plan() []Todo {
	return cc.view().Todos
}

// StateGet reads key as the call sees it: its own write, else the
// committed value, as JSON gives it back. A bundle's call that cannot
// reach its engine reads nothing.
func (cc *CallContext) StateGet(key string) (any, bool) {
	var got bundle.Value
	if cc.hooks != nil {
		_ = cc.hooks.request(cc.ctx, "", bundle.TypeStateGet, bundle.Key{Key: key}, &got)
	} else {
		got.Value, got.Found = cc.view().Values[key]
	}
	var v any
	_ = json.Unmarshal(got.Value, &v)
	return v, got.Found
}

// StateSet records a write of key on the run; Commit applies it. It fails
// for a value JSON cannot hold, and in a bundle with the error of its
// engine's hook.
func (cc *CallContext) StateSet(key string, value any) error {
	raw, err := json.Marshal(value)
	switch {
	case err != nil:
		return fmt.Errorf("state %q: %w", key, err)
	case cc.hooks != nil:
		return cc.hooks.request(cc.ctx, "", bundle.TypeStateSet, bundle.StateSet{Key: key, Value: raw}, new(struct{}))
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.State = append(cc.out.Writes.State, stateWrite{Key: key, Value: raw})
	return nil
}

// StateDelete records a delete of key on the run; Commit applies it.
func (cc *CallContext) StateDelete(key string) {
	if cc.hooks != nil {
		_ = cc.hooks.request(cc.ctx, "", bundle.TypeStateDelete, bundle.Key{Key: key}, new(struct{}))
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

// changePlan applies a plan tool's change to the plan the call sees and
// keeps the plan it leaves, and the window effect it asks for, for
// Commit.
func (cc *CallContext) changePlan(change planChange) (string, error) {
	v := cc.view()
	todos, doc, effect, out, err := change(slices.Clone(v.Todos), v.Document)
	if err != nil {
		return "", err
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.Plan = &planWrite{Todos: todos, Document: doc, Effect: effect}
	return out, nil
}

// spawn starts a child session of this session that runs the specialist
// name on task: with fork, from a copy of the session's context window and
// user state as of the call, else from task alone. Its id,
// {session}/j/{name}/{unique}, is made once, and logged with the call's
// outcome. With wait the call waits and the child's output is its result,
// without its tool running again; otherwise the output arrives later as
// an inbox message. A request the model can fix fails with a correction.
func (cc *CallContext) spawn(name, task string, wait, fork bool) (Job, error) {
	name, task = strings.TrimSpace(name), strings.TrimSpace(task)
	switch {
	case !slices.Contains(cc.specialists, name):
		return Job{}, Correctionf(ErrNotFound, "%q is not a registered specialist. Pass a name from the available specialists", name)
	case task == "":
		return Job{}, Correctionf(ErrInvalid, "a task is required. Describe the specialist's goal and constraints")
	}
	j := Job{ID: fmt.Sprintf("%s/j/%s/%s", cc.sessionID, name, uuid.NewString()), Name: name}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Starts = append(cc.out.Starts, JobStart{ID: j.ID, Name: name, Task: task, Fork: fork})
	if wait {
		cc.out.Await = j.ID
	}
	return j, nil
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
// job, when the job's bundle stream was lost: the job runs again from its
// call (ToolRunner.Replay).
type JobRun func(ctx context.Context, effects Effects, emit func(session.Event), end func(output string, err error) error) error

// Logged is what a run of a call leaves once the runtime logged its
// outcome (ok), or will not log it: the runs of the jobs the outcome
// queued, by id, for the runtime to start; none when !ok. The runtime
// calls it once for each run.
type Logged func(ok bool) map[string]JobRun

// noJobs is the Logged of a run that queued nothing.
func noJobs(bool) map[string]JobRun { return nil }

// logged is the Logged of the run whose outcome queued queued: a bundle
// tool's call stream answers its end with them (or is reset), and their
// runs are the ones the run queued.
func (cc *CallContext) logged(queued []Job) Logged {
	return func(ok bool) map[string]JobRun {
		if cc.bundle != nil {
			cc.bundle.logged(ok, queued)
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

// cancelChild stops one running job or specialist of this session and
// drops it from the children. An id that names none fails with a
// correction.
func (cc *CallContext) cancelChild(id string) error {
	if !slices.ContainsFunc(cc.in.Running, func(j Job) bool { return j.ID == id }) {
		return Correctionf(ErrNotFound, "%q is none of the session's jobs or specialists. Call list_children and pass an id from that list", id)
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Cancels = append(cc.out.Cancels, id)
	return nil
}
