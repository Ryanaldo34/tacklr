package engine

import (
	"encoding/json"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// roundCall is one tool call of a round: the input of its next run and what its
// last run did. The session keeps it in its open round, runs it with
// harness.runCall, and commit applies it once the round is complete.
type roundCall struct {
	In  callIn  `json:"in"`
	Out callOut `json:"out"`
}

// asking reports whether the call waits for its user to answer its ask.
func (c roundCall) asking() bool { return !c.Out.done() && c.Out.Ask != nil && c.In.Answer == nil }

// callIn is the input of a run of a call, beside the session's State and
// the turn's mounts: the call, the user's answer to its ask, the end of
// the specialist it waits on, the session's running jobs and specialists,
// and whether the session's auto-approve is on, which middleware sees.
type callIn struct {
	Tool   message.ToolCall `json:"tool"`
	Answer *session.Answer  `json:"answer,omitempty"`
	// JobEnd is the end of the specialist the call waits on: the call is
	// done with it.
	JobEnd      *jobEnd       `json:"jobEnd,omitempty"`
	Running     []hostapi.Job `json:"running,omitempty"`
	AutoApprove bool          `json:"autoApprove,omitempty"`
}

// callOut is how a run of a call ended: with its result (Done), asking its
// user (Ask), or waiting on a specialist (Await); the instruction its
// middleware's Before gave it; and what it asks for: the shared state it
// writes, which Commit applies once the call is done, the specialists it
// starts, the jobs it queues and the children it stops. It is plain data,
// as the session's log holds it.
type callOut struct {
	Result      *message.Message `json:"result,omitempty"`
	Instruction instruction      `json:"instruction,omitzero"`
	Ask         *session.Ask     `json:"ask,omitempty"`
	Await       string           `json:"await,omitempty"`
	Starts      []jobStart       `json:"starts,omitempty"`
	Queued      []hostapi.Job    `json:"queued,omitempty"`
	Cancels     []string         `json:"cancels,omitempty"`
	Writes      callWrites       `json:"writes,omitzero"`
}

// done reports whether the call has its result.
func (o callOut) done() bool { return o.Result != nil }

// waits reports whether the call waits on a specialist.
func (o callOut) waits() bool { return !o.done() && o.Await != "" }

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

// planWrite is the plan a plan tool's call leaves: its todos and
// document, and what it does to the window when the call's round commits.
type planWrite struct {
	Todos    []agenthost.Todo `json:"todos"`
	Document string           `json:"document,omitempty"`
	Effect   planEffect       `json:"effect,omitempty"`
}

// planEffect is what a call's plan write (the plan.set hook) does to the
// context window once the call's round commits.
type planEffect int

const (
	// planEffectNone leaves the window as it is.
	planEffectNone planEffect = iota
	// planEffectHandoff rebuilds the window for the next open todos.
	planEffectHandoff
	// planEffectInstall sets the window to its first user message and the
	// plan document.
	planEffectInstall
)

// planEffects are the effects' names on the agent host link.
var planEffects = [...]string{planEffectNone: agenthost.EffectNone, planEffectHandoff: agenthost.EffectHandoff, planEffectInstall: agenthost.EffectInstall}
