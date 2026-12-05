package tacklr

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"

	"github.com/ryanaldo34/tacklr/brain"
)

// CallContext is what a tool call's tool gets for one run: the session's id
// and plan, the turn's credentials, progress events, the session's user
// state, Park, and the session's jobs. Each run of a call gets its own, so
// calls run at once without sharing state. A run reads its own writes
// first, then the session's State; it writes only here, and Commit applies
// the writes of the call's last run once the call is done. A tool may use
// it from goroutines; once RunCall returned, its writes and updates go
// nowhere.
type CallContext struct {
	in          CallIn
	st          State
	bindings    []mount.Binding
	emit        func(session.Event)
	sessionID   string
	specialists []*Specialist
	maxJobs     int
	resources   *resources

	mu  sync.Mutex
	out CallOut
	// asked is how many parks the run reached; answerErr is an answer one
	// of them refused.
	asked     int
	answerErr error
	// sealed is set once RunCall returned.
	sealed bool
}

// seal ends the run: it is the run's outcome and the answer a park
// refused. Later writes land on an outcome no one reads, and later
// updates are not sent.
func (cc *CallContext) seal() (CallOut, error) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	out := cc.out
	cc.out, cc.sealed = CallOut{}, true
	return out, cc.answerErr
}

// view is the session's State as the run sees it: its own writes on top,
// as Commit will apply them.
func (cc *CallContext) view() State {
	cc.mu.Lock()
	w := cc.out.Writes
	cc.mu.Unlock()
	return cc.st.apply(w)
}

// CurrentToolCallID is this call's id. A call's tool can run more than
// once: again after each answer to its park, and again after a crash that
// came before its result was logged. A tool with external side effects (a
// write, a send, a charge) passes the id as its idempotency key so a second
// run does not repeat them.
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

// Park asks the user intr. The call parks on it: Park returns intr as the
// error the tool propagates, and the call runs again once the user
// answered. In that run, and every later one, the same Park returns intr
// with the answer (Interrupt.Return) and a nil error: a run's n-th Park
// takes the call's n-th answer, so a tool may ask several questions in
// turn.
func (cc *CallContext) Park(intr Interrupt) (Interrupt, error) {
	if err := cc.ask(intr); err != nil {
		return nil, err
	}
	return intr, nil
}

// ask gives the run's next park the call's next answer, or parks the call
// on intr when it has none: the error is then intr. An answer intr refuses
// fails the run.
func (cc *CallContext) ask(intr Interrupt) error {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	n := cc.asked
	cc.asked++
	if n >= len(cc.in.Answers) {
		return intr
	}
	if err := intr.Return(cc.in.Answers[n]); err != nil {
		cc.answerErr = fmt.Errorf("answer %d to tool call %s: %w", n, cc.in.Tool.ID, err)
		return cc.answerErr
	}
	return nil
}

// remember keeps the always-answer a permission prompt got; a once-answer
// is not remembered.
func (cc *CallContext) remember(perm *ToolPermissionInterrupt) {
	var d permissionDecision
	switch perm.SelectedKind {
	case PermissionAllowAlways:
		d = permAllowAlways
	case PermissionRejectAlways:
		d = permDenyAlways
	default:
		return
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.out.Writes.Permissions = append(cc.out.Writes.Permissions, permissionWrite{Tool: perm.ToolName, Decision: d})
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

// Schedule starts a child session of this session that runs the
// registered specialist job.Name on job.Task: a model specialist or one
// with a Run func. A call that runs again names the same child, so the child
// starts once. With JobRequest.Wait the call waits and the child's output
// is its result, without its tool running again; otherwise the output
// arrives later as an inbox message.
// Pass the id to Jobs or CancelJob. A request the model can fix fails with
// a correction.
func (cc *CallContext) Schedule(_ context.Context, job JobRequest) (Job, error) {
	name, task := strings.TrimSpace(job.Name), strings.TrimSpace(job.Task)
	switch {
	case name == "":
		return Job{}, Correctionf(ErrInvalid, "a job name is required. Pass a name from the available specialists")
	case !slices.ContainsFunc(cc.specialists, func(s *Specialist) bool { return s.Name == name }):
		return Job{}, Correctionf(ErrNotFound, "%s is not a registered specialist. Pass a name from the available specialists", name)
	case task == "":
		return Job{}, Correctionf(ErrInvalid, "a task is required. Describe the job's goal and constraints")
	}
	j := Job{ID: ChildID(cc.sessionID, name, cc.CurrentToolCallID()), Name: name}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if jobs := cc.jobs(); !slices.ContainsFunc(jobs, func(o Job) bool { return o.ID == j.ID }) {
		if n := len(jobs); cc.maxJobs > 0 && n >= cc.maxJobs {
			return Job{}, Correctionf(ErrInvalid, "%s: this session already runs %d jobs, the most it may run at once. Wait for one to finish, or stop one with cancel_child", name, n)
		}
		cc.out.Starts = append(cc.out.Starts, JobStart{ID: j.ID, Name: name, Task: task})
	}
	if job.Wait {
		cc.out.Await = j.ID
	}
	return j, nil
}

// jobs are the session's running jobs and the ones this run started. Call
// it with cc.mu held.
func (cc *CallContext) jobs() []Job {
	out := slices.Clone(cc.in.Running)
	for _, s := range cc.out.Starts {
		out = append(out, Job{ID: s.ID, Name: s.Name})
	}
	return out
}

// Jobs is the session's running jobs and the ones this run started. A
// specialist child waiting for input still runs.
func (cc *CallContext) Jobs() []Job {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return cc.jobs()
}

// CancelJob stops one job of this session and drops it from Jobs. An id
// that names no job fails with a correction.
func (cc *CallContext) CancelJob(_ context.Context, id string) error {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if !slices.ContainsFunc(cc.jobs(), func(j Job) bool { return j.ID == id }) {
		return Correctionf(ErrNotFound, "job %q is unknown. Call list_children and pass an id from that list", id)
	}
	cc.out.Cancels = append(cc.out.Cancels, id)
	return nil
}
