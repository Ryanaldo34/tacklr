package tacklr

import (
	"encoding/json"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Call is one tool call of a round: the input of its next run and what its
// last run did. The session keeps it in its open round, runs it with
// Harness.RunCall, and Commit applies it once the round is complete.
type Call struct {
	In  CallIn  `json:"in"`
	Out CallOut `json:"out"`
}

// Asking reports whether the call waits for its user to answer its ask.
func (c Call) Asking() bool { return !c.Out.Done() && c.Out.Ask != nil && c.In.Answer == nil }

// CallIn is the input of a run of a call, beside the session's State and
// the turn's mounts: the call, the user's answer to its ask, the end of
// the specialist it waits on, the session's running jobs and specialists,
// and whether the session's auto-approve is on
// (ToolInvocation.AutoApprove).
type CallIn struct {
	Tool   message.ToolCall `json:"tool"`
	Answer *session.Answer  `json:"answer,omitempty"`
	// JobEnd is the end of the specialist the call waits on: the call is
	// done with it.
	JobEnd      *JobEnd `json:"jobEnd,omitempty"`
	Running     []Job   `json:"running,omitempty"`
	AutoApprove bool    `json:"autoApprove,omitempty"`
}

// CallOut is how a run of a call ended: with its result (Done), asking its
// user (Ask), or waiting on a specialist (Await); the instruction its
// middleware's Before gave it; and what it asks for: the shared state it
// writes, which Commit applies once the call is done, the specialists it
// starts, the jobs it queues and the children it stops.
type CallOut struct {
	Result      *message.Message `json:"result,omitempty"`
	Instruction Instruction      `json:"instruction,omitzero"`
	Effect      ToolResultEffect `json:"effect,omitempty"`
	Ask         *session.Ask     `json:"ask,omitempty"`
	Await       string           `json:"await,omitempty"`
	Starts      []JobStart       `json:"starts,omitempty"`
	Queued      []Job            `json:"queued,omitempty"`
	Cancels     []string         `json:"cancels,omitempty"`
	Writes      callWrites       `json:"writes,omitzero"`
	// Runs are the runs of the jobs Queued, by id, which the runtime
	// starts once the call's outcome is logged. They are code: never
	// logged.
	Runs map[string]JobRun `json:"-"`
	// Renewed are the bindings whose tokens the call's source refreshed
	// (CallContext.Renewed). They are credentials: the engine seals them
	// with the session's, and never logs them.
	Renewed []mount.Binding `json:"-"`
}

// Done reports whether the call has its result.
func (o CallOut) Done() bool { return o.Result != nil }

// Waits reports whether the call waits on a specialist.
func (o CallOut) Waits() bool { return !o.Done() && o.Await != "" }

// Text is a done call's result text: what its tool-result event carried.
func (o CallOut) Text() string { return o.Result.Content }

// callWrites is the shared session state one run of a call changed, in
// order. Commit applies each done call's writes in call order, so calls that
// ran at once all land, and a later write of a key wins. Plan is the plan a
// plan tool left: plan tools run alone in their round.
type callWrites struct {
	State       []stateWrite      `json:"state,omitempty"`
	Permissions []permissionWrite `json:"permissions,omitempty"`
	Rests       []restWrite       `json:"rests,omitempty"`
	Plan        *planWrite        `json:"plan,omitempty"`
}

// stateWrite sets a user-state key, or deletes it.
type stateWrite struct {
	Key     string          `json:"key"`
	Value   json.RawMessage `json:"value,omitempty"`
	Deleted bool            `json:"deleted,omitempty"`
}

// permissionWrite remembers the user's always-answer for a tool.
type permissionWrite struct {
	Tool   string                   `json:"tool"`
	Option session.PermissionOption `json:"option"`
}

type restWrite struct {
	Key  string     `json:"key"`
	Rest brain.Rest `json:"rest"`
}

// planWrite is the plan a plan tool's call leaves: its todos and document.
type planWrite struct {
	Todos    []Todo `json:"todos"`
	Document string `json:"document,omitempty"`
}
