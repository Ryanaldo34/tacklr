package harness

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// runContext is what a run of a tool's call and a run of a job it queued
// share: the run's context, which side effects run in; the session's id
// and its root's; the turn's mounts; the call's id and emit for its
// progress updates; the prefix of the stable keys of its side effects and
// the ids of its jobs ({session}/{call}, or a job's id); its side effects
// as the session's log holds them, and whether the run is a replay
// (Harness.Replay), which runs none; with the keys this run used and the
// error that failed the run whatever its code returns.
type runContext struct {
	ctx       context.Context
	sessionID string
	root      string
	bindings  []mount.Binding
	callID    string
	emit      func(session.Event)
	scope     string
	effects   Effects
	replay    bool

	mu    sync.Mutex
	used  map[string]bool
	fatal error
}

// Bindings are the turn's mounts: the user's folders the workspace
// mounts, which hold no secret. Each call gets its own copy.
func (r *runContext) Bindings() []mount.Binding {
	out := make([]mount.Binding, len(r.bindings))
	for i, b := range r.bindings {
		b.Params = maps.Clone(b.Params)
		out[i] = b
	}
	return out
}

// emitUpdate sends a progress update of the call to the subscribers that
// listen now.
func (r *runContext) emitUpdate(message string) {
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

// callContext is the engine's side of a run of one tool call: the
// session's State as the call reads it, and what the run writes, asks,
// starts, queues and stops (out), which the call's hooks fill. Each call
// gets its own, so calls run at once without sharing state. A run reads
// its own writes first, then the session's State; it writes only here,
// and Commit applies the writes once the call's round commits.
type callContext struct {
	runContext
	in          CallIn
	st          State
	specialists []string
	out         CallOut
	runs        map[string]JobRun
	// host is the call stream of an agent host tool's run once the agent
	// host ended it, which waits for the call's outcome to be logged.
	host *callStream
}

// view is the session's State as the run sees it: its own writes on top,
// as Commit will apply them.
func (cc *callContext) view() State {
	cc.mu.Lock()
	w := cc.out.Writes
	cc.mu.Unlock()
	return cc.st.apply(w)
}

// todoStatuses are the statuses a todo may have.
var todoStatuses = []string{agenthost.TodoPending, agenthost.TodoInProgress, agenthost.TodoCompleted}

// setPlan records p as the plan the call leaves, which Commit makes the
// session's once the call is done, with the effect named effect on the
// context window once the call's round commits; the call's last setPlan
// wins. A todo whose status is none of pending, in_progress and completed,
// and an effect that is none of PlanEffect's, fail with a correction.
func (cc *callContext) setPlan(p agenthost.Plan, name string) error {
	for _, t := range p.Todos {
		if !slices.Contains(todoStatuses, t.Status) {
			return fault.Correctionf(fault.ErrInvalid, "todo %q has status %q. Pass one of pending, in_progress, completed", t.Title, t.Status)
		}
	}
	effect := PlanEffect(slices.Index(planEffects[:], name))
	if effect < 0 {
		return fault.Correctionf(fault.ErrInvalid, "plan effect %q is none of none, handoff, install", name)
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.Plan = &planWrite{Todos: slices.Clone(p.Todos), Document: p.Document, Effect: effect}
	return nil
}

// ask records q as the call's ask, which parks it once its tool returns.
// A question with no text, or with a choice that is empty or repeated,
// fails with a correction for the model. A run asks at most once: a
// second ask fails the call with ErrInvalid.
func (cc *callContext) ask(q session.QuestionAsk) error {
	asked := &session.QuestionAsk{Text: strings.TrimSpace(q.Text)}
	if asked.Text == "" {
		return fault.Correctionf(fault.ErrInvalid, "question is required. Pass what to ask the user")
	}
	for _, c := range q.Choices {
		if c = strings.TrimSpace(c); c == "" || slices.Contains(asked.Choices, c) {
			return fault.Correctionf(fault.ErrInvalid, "choice %q is empty or repeated. Pass distinct, non-empty choices", c)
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
		return cc.fail(fmt.Errorf("%w: call %s asked its user twice in one run. A call asks once per run", fault.ErrInvalid, cc.callID))
	}
	return nil
}

// ended is how the call's run that returned out and err ended: with the
// error that failed it, whatever it returned (result); parked, with
// neither output nor error, once it asked its user; else as it returned.
func (cc *callContext) ended(out string, err error) (string, error) {
	out, err = cc.result(out, err)
	cc.mu.Lock()
	asked := cc.out.Ask != nil
	cc.mu.Unlock()
	if asked && err == nil {
		return "", nil
	}
	return out, err
}

// write records the writes of state, a key and its JSON value or a
// delete, on the run; Commit applies them.
func (cc *callContext) write(w stateWrite) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.State = append(cc.out.Writes.State, w)
}

// rest is the ranked remainder of the last call of tool, as the call
// sees it.
func (cc *callContext) rest(tool string) brain.Rest {
	return cc.view().Rests[tool]
}

func (cc *callContext) setRest(tool string, rest brain.Rest) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.Rests = append(cc.out.Writes.Rests, restWrite{Key: tool, Rest: rest})
}

// spawn starts the specialist s names on its task, once the call is done.
// The child's id, {session}/j/{name}/{unique}, is made once and logged
// with the call's outcome. With s.Block the call waits for the child, and
// the child's output is its result, whatever the tool returns, without its
// tool running again; otherwise the output arrives later as a message to
// the session. A specialist the session may not start, and an empty task,
// fail with a correction for the model.
func (cc *callContext) spawn(s agenthost.Spawn) (Job, error) {
	name, task := strings.TrimSpace(s.Specialist), strings.TrimSpace(s.Task)
	switch {
	case !slices.Contains(cc.specialists, name):
		return Job{}, fault.Correctionf(fault.ErrNotFound, "%q is not a registered specialist. Pass a name from the available specialists", name)
	case task == "":
		return Job{}, fault.Correctionf(fault.ErrInvalid, "a task is required. Describe the specialist's goal and constraints")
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

// cancelChild stops the running job or specialist id of the session, and
// drops it from the children, once the call is done. An id that is none
// of the session's running children fails with a correction for the
// model.
func (cc *callContext) cancelChild(id string) error {
	if !slices.ContainsFunc(cc.in.Running, func(j Job) bool { return j.ID == id }) {
		return fault.Correctionf(fault.ErrNotFound, "%q is none of the session's jobs or specialists. Call list_children and pass an id from that list", id)
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Cancels = append(cc.out.Cancels, id)
	return nil
}

// JobRun is the run of a job a call queued, as the runtime runs it in the
// background: on ctx, with the job's side effects as the session's log
// holds them, and emit for its progress updates. It ends the job with
// end, which logs the job's output or why it failed, and returns end's
// error. It fails with registry.ErrLost, without ending the job, when the
// job's agent host stream was lost: the job runs again from its call
// (Harness.Replay).
type JobRun func(ctx context.Context, effects Effects, emit func(session.Event), end func(output string, err error) error) error

// Logged is what a run of a call leaves once the runtime logged its
// outcome (ok), or will not log it: the runs of the jobs the outcome
// queued, by id, for the runtime to start; none when !ok. The runtime
// calls it once for each run.
type Logged func(ok bool) map[string]JobRun

// noJobs is the Logged of a run that queued nothing.
func noJobs(bool) map[string]JobRun { return nil }

// logged is the Logged of the run whose outcome queued queued: an agent
// host tool's call stream answers its end with them (or is reset), and
// their runs are the ones the run queued.
func (cc *callContext) logged(queued []Job) Logged {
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

// queue queues the job key of the call, whose run run gives by the job's
// id, sharing the key space of the call's side effects (beginEffect): the
// job, and whether it ended already, which a rerun of the call gives it
// without queueing it again.
func (cc *callContext) queue(key string, run func(id string) JobRun) (Job, bool, error) {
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

// errNoTool is the correction of a call to a tool the agent does not
// have, or whose agent host refused it.
var errNoTool = fault.Correctionf(fault.ErrNotFound, "not found. That is not a registered tool. Use a name from the available tools")

// ErrInterrupted is the cause of a step's context that the user's
// interrupt cancelled (context.Cause): each tool call of the step that has
// not ended ends as failed with it, the result the model sees.
var ErrInterrupted = errors.New("interrupted by the user")

// interrupted is ErrInterrupted once the user interrupted ctx, else nil.
func interrupted(ctx context.Context) error {
	if errors.Is(context.Cause(ctx), ErrInterrupted) {
		return ErrInterrupted
	}
	return nil
}
