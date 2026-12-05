package tacklr

import (
	"encoding/json"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Call is one tool call of a round: the input of its next run and what its
// last run did. The session keeps it in its open round, runs it with
// Harness.RunCall, and Commit applies it once the round is complete.
type Call struct {
	In  CallIn  `json:"in"`
	Out CallOut `json:"out"`
	// Err is why the call's run failed, when it did: not the tool's own
	// failure, which is the call's result. It does not travel.
	Err error `json:"-"`
}

// CallIn is everything a run of a call reads: the call, the answers its
// parks got so far, the end of the job it waits on, the session's running
// jobs, and, set by the runtime for the run, the session's State and the
// turn's mounts. A run on the same CallIn does the same thing, so the log
// keeps a call's CallIn with its CallOut and a fork runs it again.
type CallIn struct {
	Tool message.ToolCall `json:"tool"`
	// Answers are the user's answers to the call's parks, in order: the
	// n-th park of a run takes the n-th answer.
	Answers [][]byte `json:"answers,omitempty"`
	// JobEnd is the end of the job the call waits on: the call is done
	// with it.
	JobEnd  *JobEnd `json:"jobEnd,omitempty"`
	Running []Job   `json:"running,omitempty"`

	State    State           `json:"-"`
	Bindings []mount.Binding `json:"-"`
}

// CallOut is how a run of a call ended: with its result (Done), parked on
// an interrupt the user answers (Park), or waiting on a job (Await); and
// what it asks for: the shared state it writes, which Commit applies once
// the call is done, and the jobs it starts and stops.
type CallOut struct {
	Result  *message.Message `json:"result,omitempty"`
	Effect  ToolResultEffect `json:"effect,omitempty"`
	Park    *Park            `json:"park,omitempty"`
	Await   string           `json:"await,omitempty"`
	Starts  []JobStart       `json:"starts,omitempty"`
	Cancels []string         `json:"cancels,omitempty"`
	Writes  callWrites       `json:"writes,omitzero"`
}

// Done reports whether the call has its result.
func (o CallOut) Done() bool { return o.Result != nil }

// Parked reports whether the call waits on its park.
func (o CallOut) Parked() bool { return !o.Done() && o.Park != nil }

// Waits reports whether the call waits on a job.
func (o CallOut) Waits() bool { return !o.Done() && o.Await != "" }

// Text is a done call's result text: what its tool-result event carried.
func (o CallOut) Text() string { return o.Result.Content }

// Park is a call's interrupt as the client sees it. InterruptID is the call
// id; Resume answers it by that id.
type Park struct {
	InterruptID string `json:"interruptId"`
	Data        []byte `json:"data,omitempty"`
}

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

type permissionWrite struct {
	Tool     string             `json:"tool"`
	Decision permissionDecision `json:"decision"`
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
