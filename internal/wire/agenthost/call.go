package agenthost

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// The frame types of a call stream. The engine sends open, a notification,
// once the agent host attached; the agent host answers opened, or refused when it
// does not have the call's tool. Then the agent host sends
// hook requests, update notifications and end, which the engine answers
// with a result whose body is Logged once the call's outcome is logged.
// The jobs the call queued then run on the stream: their frames carry their
// key, and each ends with job.end. The engine cancels one job with a
// job.cancel notification, and all of them with a stream reset.
const (
	TypeOpen           = "open"
	TypeOpened         = "opened"
	TypeRefused        = "refused"
	TypeEnd            = "end"
	TypeUpdate         = "update"
	TypeStateGet       = "state.get"
	TypeStateSet       = "state.set"
	TypeStateDelete    = "state.delete"
	TypePlanGet        = "plan.get"
	TypePlanSet        = "plan.set"
	TypeAsk            = "ask"
	TypeChildrenSpawn  = "children.spawn"
	TypeChildrenList   = "children.list"
	TypeChildrenCancel = "children.cancel"
	TypeEffectBegin    = "effect.begin"
	TypeEffectEnd      = "effect.end"
	TypeEffectFail     = "effect.fail"
	TypeJobQueue       = "job.queue"
	TypeJobEnd         = "job.end"
	TypeJobCancel      = "job.cancel"
)

// The hooks of a run that the agent host's configuration turns on: the
// knowledge hooks with knowledge, and sandbox.run with the sandbox.
const (
	TypeKnowledgeSearch  = "knowledge.search"
	TypeKnowledgeOpen    = "knowledge.open"
	TypeKnowledgeRelated = "knowledge.related"
	TypeKnowledgeSave    = "knowledge.save"
	TypeKnowledgeLink    = "knowledge.link"
	TypeSandboxRun       = "sandbox.run"
)

// Mode is how a call stream runs its tool: ModeRun runs a call, and
// ModeReplay runs a call whose outcome is logged again, to get back the
// jobs it queued that a restart or a lost stream stopped.
type Mode string

const (
	ModeRun    Mode = "run"
	ModeReplay Mode = "replay"
)

// Open is the body of open: the session the stream is bound to, the call,
// the user's answer to the question the call asked when it runs again with
// it, and the deadline of its run when its tool has a timeout.
type Open struct {
	Mode     Mode       `json:"mode"`
	Session  Session    `json:"session"`
	Call     Call       `json:"call"`
	Answer   *Answer    `json:"answer,omitempty"`
	Deadline *time.Time `json:"deadline,omitempty"`
}

// Answer is the user's answer to a question: the index of one of its
// choices, or text of the user's own.
type Answer struct {
	Choice *int   `json:"choice,omitempty"`
	Text   string `json:"text,omitempty"`
}

// Question is the body of ask: what the call asks its user, and the
// answers it offers.
type Question struct {
	Text    string   `json:"text"`
	Choices []string `json:"choices,omitempty"`
}

// The window effects of plan.set.
const (
	EffectNone    = "none"
	EffectHandoff = "handoff"
	EffectInstall = "install"
)

// Plan is the result of plan.get: the session's plan as the call sees it.
type Plan struct {
	Todos    []Todo `json:"todos"`
	Document string `json:"document,omitempty"`
}

// Todo is one item of a plan.
type Todo struct {
	Title       string `json:"title"`
	Status      string `json:"status"`
	Description string `json:"description,omitempty"`
}

// FormatPlan is todos as the model reads them: numbered, each with its
// status, title and description.
func FormatPlan(todos []Todo) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Active plan (%d todos):\n", len(todos))
	for i, todo := range todos {
		fmt.Fprintf(&b, "%d. [%s] %s\n", i+1, todo.Status, todo.Title)
		if todo.Description != "" {
			fmt.Fprintf(&b, "   Description: %s\n", todo.Description)
		}
	}
	return strings.TrimRight(b.String(), "\n")
}

// PlanSet is the body of plan.set: the plan the call leaves, and what it
// does to the window once the call's round commits.
type PlanSet struct {
	Plan
	Effect string `json:"effect"`
}

// Spawn is the body of children.spawn: the specialist to start on task;
// with block the call waits for it, and with fork it starts from a copy of
// the session's window and user state.
type Spawn struct {
	Specialist string `json:"specialist"`
	Task       string `json:"task"`
	Block      bool   `json:"block,omitempty"`
	Fork       bool   `json:"fork,omitempty"`
}

// Child is a running job or specialist of the session: the result of
// children.spawn, and an item of Children.
type Child struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// Children is the result of children.list.
type Children struct {
	Running []Child `json:"running"`
}

// ChildID is the body of children.cancel.
type ChildID struct {
	ID string `json:"id"`
}

// Session is the session a call runs in: its id, the root of its tree,
// whose credentials it uses, its parent, its agent and specialist, its
// auto-approve, and the turn's mounts, which hold no secret.
type Session struct {
	ID          string          `json:"id"`
	Root        string          `json:"root"`
	Parent      string          `json:"parent,omitempty"`
	Agent       string          `json:"agent"`
	Specialist  string          `json:"specialist,omitempty"`
	AutoApprove bool            `json:"auto_approve,omitempty"`
	Mounts      []mount.Binding `json:"mounts,omitempty"`
}

// Call is the model's call of a tool.
type Call struct {
	ID        string `json:"id"`
	Tool      string `json:"tool"`
	Namespace string `json:"namespace,omitempty"`
	Arguments string `json:"arguments"`
}

// RefusedTool is the reason of a refused open whose tool the agent host does
// not have.
const RefusedTool = "tool"

// Refused is the body of refused: why the agent host does not run the call.
type Refused struct {
	Reason string `json:"reason"`
}

// End is the body of end and job.end: the run's output, or its error.
type End struct {
	Output string `json:"output,omitempty"`
	Error  *Error `json:"error,omitempty"`
}

// Logged is the engine's answer to end: the keys of the jobs the call
// queued, which run on the stream from now on.
type Logged struct {
	Start []string `json:"start"`
}

// Key is the body of state.get, state.delete and job.queue.
type Key struct {
	Key string `json:"key"`
}

// Value is the result of state.get.
type Value struct {
	Found bool            `json:"found"`
	Value json.RawMessage `json:"value,omitempty"`
}

// StateSet is the body of state.set.
type StateSet struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// EffectBegin is the body of effect.begin: the side effect's key and how it
// runs again when an attempt fails.
type EffectBegin struct {
	Key   string `json:"key"`
	Retry Retry  `json:"retry"`
}

// EffectStart is the result of effect.begin: the record of a side effect
// that ended before, or Go to run it.
type EffectStart struct {
	Record *Record `json:"record,omitempty"`
	Go     *Go     `json:"go,omitempty"`
}

// Record is a side effect's logged end: its value, or its error.
type Record struct {
	Value json.RawMessage `json:"value,omitempty"`
	Error *Error          `json:"error,omitempty"`
}

// Go says how the agent host runs a side effect's attempts: StableKey is the
// key every rerun gives it, TimeoutMS bounds each attempt, and Refresh says
// whether an attempt whose credentials expired refreshes them.
type Go struct {
	StableKey string `json:"stable_key"`
	TimeoutMS int    `json:"timeout_ms,omitempty"`
	Refresh   bool   `json:"refresh,omitempty"`
}

// EffectEnd is the body of effect.end: the value a side effect ended with.
type EffectEnd struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// EffectFail is the body of effect.fail: the error an attempt failed with,
// by its kind, and the credentials that lapsed in it.
type EffectFail struct {
	Key     string   `json:"key"`
	Kind    string   `json:"kind"`
	Text    string   `json:"text"`
	Expired []string `json:"expired,omitempty"`
}

// The verdicts of effect.fail.
const (
	VerdictRetry    = "retry"
	VerdictTerminal = "terminal"
	VerdictFatal    = "fatal"
	VerdictStop     = "stop"
)

// Verdict is the result of effect.fail: run the next attempt, end with
// Error (terminal, or fatal to the call), or stop with the attempt's own
// error. The engine waits the backoff before it answers retry.
type Verdict struct {
	Verdict string `json:"verdict"`
	Error   *Error `json:"error,omitempty"`
}

// Update is the body of update.
type Update struct {
	Message string `json:"message"`
}

// Queued is the result of job.queue: the job's id, and whether it ended
// already.
type Queued struct {
	ID    string `json:"id"`
	Ended bool   `json:"ended,omitempty"`
}
