package tacklr

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"

	"github.com/ryanaldo34/tacklr/brain"
)

// CallContext is what a tool call's tool gets for its run: the session's
// id and plan, the turn's credentials, progress events, the session's user
// state, and the session's jobs. Each call gets its own, so calls run at
// once without sharing state. A run reads its own writes first, then the
// session's State; it writes only here, and Commit applies the writes once
// the call's round commits. A tool may use it from goroutines; once
// RunCall returned, its writes and updates go nowhere. A job's run
// (Queue) gets one of its own, whose writes go nowhere.
type CallContext struct {
	// ctx is the run's context, which side effects run in.
	ctx       context.Context
	in        CallIn
	st        State
	bindings  []mount.Binding
	emit      func(session.Event)
	sessionID string
	// scope is the prefix of the stable keys of the run's side effects
	// and the ids of its jobs: {session}/{call}, and a job's id for a
	// job's run, whose key job is.
	scope       string
	job         string
	specialists []*Specialist
	resources   *resources
	effects     Effects

	mu  sync.Mutex
	out CallOut
	// sealed is set once RunCall returned.
	sealed bool
	// used are the keys of the run's side effects, and fatal the error
	// that failed the call whatever its tool returns.
	used  map[string]bool
	fatal error
}

// seal ends the run and is its outcome. Later writes land on an outcome
// no one reads, and later updates are not sent.
func (cc *CallContext) seal() CallOut {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	out := cc.out
	cc.out, cc.sealed = CallOut{}, true
	return out
}

// view is the session's State as the run sees it: its own writes on top,
// as Commit will apply them.
func (cc *CallContext) view() State {
	cc.mu.Lock()
	w := cc.out.Writes
	cc.mu.Unlock()
	return cc.st.apply(w)
}

// CurrentToolCallID is this call's id. A call's tool runs once, and again
// only after a crash that came before its outcome was logged. A tool runs
// its external effects in SideEffect, which runs each once and gives it
// its own stable key.
func (cc *CallContext) CurrentToolCallID() string {
	return cc.in.Tool.ID
}

// SessionID is the id of the session the call runs in.
func (cc *CallContext) SessionID() string {
	return cc.sessionID
}

// Bindings are the turn's mounts with their credentials: the ones the
// workspace mounts, including those it leaves unmounted. A tool that calls a
// connected source itself takes the source's token from here. Each call gets
// its own copy.
func (cc *CallContext) Bindings() []mount.Binding {
	out := make([]mount.Binding, len(cc.bindings))
	for i, b := range cc.bindings {
		b.Params = maps.Clone(b.Params)
		out[i] = b
	}
	return out
}

// Renewed gives the session the bindings whose tokens the call's source
// refreshed, with their new credentials. The session keeps them sealed
// with its credentials, never in its log, and its later calls get them.
func (cc *CallContext) Renewed(bindings ...mount.Binding) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Renewed = append(cc.out.Renewed, bindings...)
}

// Plan is the session's plan as the call sees it: the committed todos with
// this run's own plan changes on top.
func (cc *CallContext) Plan() []Todo {
	return cc.view().Todos
}

// EmitUpdate sends a progress update for the call to the subscribers that
// listen now.
func (cc *CallContext) EmitUpdate(message string) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if !cc.sealed {
		cc.emit(session.Event{Type: session.EventToolUpdate, Content: message, MessageID: cc.CurrentToolCallID()})
	}
}

// StateGet reads key as the call sees it: its own write, else the
// committed value, as JSON gives it back.
func (cc *CallContext) StateGet(key string) (any, bool) {
	raw, ok := cc.view().Values[key]
	var v any
	_ = json.Unmarshal(raw, &v)
	return v, ok
}

// StateSet records a write of key on the run; Commit applies it.
func (cc *CallContext) StateSet(key string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("state %q: %w", key, err)
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.State = append(cc.out.Writes.State, stateWrite{Key: key, Value: raw})
	return nil
}

// StateDelete records a delete of key on the run; Commit applies it.
func (cc *CallContext) StateDelete(key string) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.State = append(cc.out.Writes.State, stateWrite{Key: key, Deleted: true})
}

// rest is the ranked remainder of the last call of tool, as the call
// sees it.
func (cc *CallContext) rest(tool string) brain.Rest {
	return cc.view().rests[tool]
}

func (cc *CallContext) setRest(tool string, rest brain.Rest) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.Rests = append(cc.out.Writes.Rests, restWrite{Key: tool, Rest: rest})
}

// changePlan applies a plan tool's change to the plan the call sees and
// keeps the plan it leaves for Commit.
func (cc *CallContext) changePlan(change planChange) (ToolOutcome, error) {
	v := cc.view()
	todos, doc, out, err := change(slices.Clone(v.Todos), v.Document)
	if err != nil {
		return ToolOutcome{}, err
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.Plan = &planWrite{Todos: todos, Document: doc}
	return out, nil
}

// spawn starts a child session of this session that runs the registered
// specialist name on task: with fork, from a copy of the session's context
// window and user state as of the call, else from task alone. Its id,
// {session}/j/{name}/{unique}, is made once, and logged with the call's
// outcome. With wait the call waits and the child's output is its result,
// without its tool running again; otherwise the output arrives later as
// an inbox message. A request the model can fix fails with a correction.
func (cc *CallContext) spawn(name, task string, wait, fork bool) (Job, error) {
	name, task = strings.TrimSpace(name), strings.TrimSpace(task)
	switch {
	case name == "":
		return Job{}, Correctionf(ErrInvalid, "a specialist name is required. Pass a name from the available specialists")
	case !slices.ContainsFunc(cc.specialists, func(s *Specialist) bool { return s.Name == name }):
		return Job{}, Correctionf(ErrNotFound, "%s is not a registered specialist. Pass a name from the available specialists", name)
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

// JobRun is the run of a job a call queued (CallContext.Queue), as the
// runtime runs it in the background: on ctx, with the job's side effects
// as the session's log holds them, and emit for its progress updates. It
// returns the job's output, the bindings whose tokens it renewed, and why
// it failed.
type JobRun func(ctx context.Context, effects Effects, emit func(session.Event)) (string, []mount.Binding, error)

// Queue queues fn as the job key of the call: a long-running side effect
// that runs in the background, and returns its id at once, for the tool to
// return to the model, which goes on with its next reply. The job starts
// once the call's result is logged, with it; its end (fn's output, or its
// error) is logged as a side effect of the call and arrives as a message
// to the session, whose turn waits for it. list_children lists it and
// cancel_child stops it, as Cancel and Close do.
//
// key names the job in its call, as a side effect's key does (a key used
// twice fails the call). fn gets a CallContext of its own, jc, whose side
// effects (SideEffect) are the job's: a restart that stopped the job runs
// the call's tool again from its logged arguments, on the same rule as a
// side effect's rerun: its side effects return their records, its result
// is dropped, and the Queue of key gives back fn, which runs again with
// the job's finished side effects returning their records. A job that
// ended returns its id without running. A job whose key the tool's rerun
// does not queue again fails, so a tool queues each of its jobs on every
// run. jc reads the session's committed state, and its writes go
// nowhere; it cannot queue jobs or ask the user. A job that ends with the
// user's credentials expired fails with that error, for the model to ask
// the user to reconnect.
func (cc *CallContext) Queue(key string, fn func(ctx context.Context, jc *CallContext) (string, error)) (Job, error) {
	if cc.job != "" {
		return Job{}, fmt.Errorf("%w: job %q queued job %q. A job cannot queue jobs", ErrInvalid, cc.job, key)
	}
	j := Job{ID: cc.scope + "/" + key, Name: key}
	rec, err := cc.beginEffect(key)
	if err != nil || rec.Value != nil || rec.Err != nil {
		return j, err
	}
	run := func(ctx context.Context, effects Effects, emit func(session.Event)) (string, []mount.Binding, error) {
		jc := &CallContext{ctx: ctx, in: cc.in, st: cc.st, bindings: cc.bindings, emit: emit, sessionID: cc.sessionID, scope: j.ID, job: key, resources: cc.resources, effects: effects}
		out, err := fn(ctx, jc)
		return out, jc.seal().Renewed, cmp.Or(jc.failure(), err)
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Queued = append(cc.out.Queued, j)
	if cc.out.Runs == nil {
		cc.out.Runs = map[string]JobRun{}
	}
	cc.out.Runs[j.ID] = run
	return j, nil
}

// jobs are the session's running jobs and the ones this run started or
// queued. Call it with cc.mu held.
func (cc *CallContext) jobs() []Job {
	out := slices.Clone(cc.in.Running)
	for _, s := range cc.out.Starts {
		out = append(out, Job{ID: s.ID, Name: s.Name})
	}
	return append(out, cc.out.Queued...)
}

// children is the session's running jobs and specialists, and the ones
// this run started or queued. A specialist waiting for input still runs.
func (cc *CallContext) children() []Job {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return cc.jobs()
}

// cancelChild stops one job or specialist of this session and drops it
// from children. An id that names none fails with a correction.
func (cc *CallContext) cancelChild(id string) error {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if !slices.ContainsFunc(cc.jobs(), func(j Job) bool { return j.ID == id }) {
		return Correctionf(ErrNotFound, "%q is none of the session's jobs or specialists. Call list_children and pass an id from that list", id)
	}
	cc.out.Cancels = append(cc.out.Cancels, id)
	return nil
}
