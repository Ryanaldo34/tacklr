package engine

import (
	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Wake kinds of a session's mailbox. A prompt or resume is also the turn-span kind.
const (
	WakePrompt = "prompt"
	WakeResume = "resume"
	WakeCancel = "cancel"
	WakeClose  = "close"
	// WakeJob is a job's or a specialist's end: its result.
	WakeJob = "job"
	// WakeRenewed is the host's word that it renewed credentials
	// (Engine.Renewed).
	WakeRenewed = "renewed"
	// wakeLapsed is a job whose credentials lapsed: it waits for them.
	wakeLapsed = "lapsed"
)

// Wake is one mailbox event. Job is set when Kind is WakeJob, and names
// the job when it is wakeLapsed, with Expired; Renewed is set when it is
// WakeRenewed.
type Wake struct {
	Kind    string
	Prompt  Prompt
	Resume  Resume
	Job     tacklr.JobEnd
	Renewed []string       `json:",omitempty"`
	Expired *mount.Expired `json:",omitempty"`
	// Trace is the trace context of the request that sent the wake (the
	// client's span), so the turn it starts or resumes is part of that
	// request's trace. The engine sets it from its context.
	Trace telemetry.Carrier `json:",omitempty"`
}

// Identity is who a session is and what it mounts. Its mounts hold no
// credentials: the host's Credentials gives them.
type Identity struct {
	// Specialist is the agent's specialist the session runs; empty runs
	// the agent.
	Specialist string
	// Parent is the session the session is a child of: it closes with it.
	Parent session.ID
	Mounts []session.MountRecipe
	// Task says the session is a specialist a call started: it runs its
	// first prompt, its task, then ends, and its parent gets how it ended.
	Task bool `json:",omitempty"`
}

// CreateSession is the input of Engine.CreateSession.
type CreateSession struct {
	SessionID  session.ID
	MCPServers []session.MCPServer
	// Mounts seeds the session recipe cache.
	Mounts []session.MountRecipe
	// Parent, when set, makes the session a child of that session: it
	// belongs to the parent's tree, which Close and Delete act on. It is
	// not one of the parent's children that list_children lists.
	Parent session.ID
	// Specialist selects one of the agent's specialists, which the
	// session runs.
	Specialist string
	// State is host values for the session's user state
	// (JSON-serializable). The first step writes them into the State;
	// tools read them with CallContext.StateGet. No tokens or clients.
	// Child sessions do not inherit this map.
	State map[string]any
	// AutoApprove turns the session's auto-approve on: middleware made
	// with tacklr.UnlessAutoApprove runs its calls without asking. Child
	// sessions do not inherit it.
	AutoApprove bool
}

// Prompt is the input of Engine.Prompt.
type Prompt struct {
	Text        string
	UserMessage *message.Message
	// MCPServers, when non-nil, replaces the session's MCP servers from its
	// next step.
	MCPServers []session.MCPServer
	// Auth is the user's folders the session mounts from its next step.
	Auth session.AuthContext
	// State is host values the turn's first step writes into the
	// session's user state. JSON-serializable values only. No tokens or
	// clients.
	State map[string]any
	// AutoApprove, when non-nil, turns the session's auto-approve on or
	// off (CreateSession.AutoApprove) from the calls the session runs
	// after it.
	AutoApprove *bool
}

// Resume is the input of Engine.Resume: the user's Answer to the ask of
// the call CallID, mounts and state. A Resume without a CallID only
// brings mounts and state.
type Resume struct {
	CallID string
	Answer session.Answer
	Auth   session.AuthContext
	// State is host values the resumed step writes into the session's
	// user state.
	State map[string]any
}

// State is a session's state as its clients and its parent see it. A
// session whose turn asks its user stays running.
type State string

const (
	Running  State = "running"
	Complete State = "complete"
	Failed   State = "failed"
	Unknown  State = "unknown"
)

// Status is a session's status: Engine.Status.
type Status struct {
	ID         session.ID
	Parent     session.ID
	State      State
	Specialist string
	Result     string
	// Asks are the asks of the turn's calls that wait on their user. A
	// session whose turn asks stays running.
	Asks []session.Ask
	// Expired is the user credentials the session waits for, when a step
	// or a job ended with them lapsed. It stays running.
	Expired *mount.Expired
	// AutoApprove is the session's auto-approve.
	AutoApprove bool
}
