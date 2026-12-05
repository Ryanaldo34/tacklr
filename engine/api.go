package engine

import (
	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// Wake kinds of a session's mailbox. A prompt or resume is also the turn-span kind.
const (
	WakePrompt = "prompt"
	WakeResume = "resume"
	WakeCancel = "cancel"
	WakeClose  = "close"
	// WakeJob is a job's end: its result.
	WakeJob = "job"
)

// Wake is one mailbox event. Job is set when Kind is WakeJob.
type Wake struct {
	Kind   string
	Prompt Prompt
	Resume Resume
	Job    tacklr.JobEnd
	// Trace is the trace context of the request that sent the wake (the
	// client's span), so the turn it starts or resumes is part of that
	// request's trace. The engine sets it from its context.
	Trace telemetry.Carrier `json:",omitempty"`
}

// Identity is who a session is and what it mounts. Its mounts hold no
// credentials: each turn applies its own.
type Identity struct {
	// Specialist is the agent's specialist the session runs; empty runs
	// the agent.
	Specialist string
	// Parent is the session the session is a child of: it closes with it.
	Parent session.ID
	Mounts []session.MountRecipe
	// Task says the session is a job a tool started: it runs its first
	// prompt, its task, then ends, and its parent gets how it ended.
	Task bool `json:",omitempty"`
}

// CreateSession is the input of Engine.CreateSession.
type CreateSession struct {
	SessionID  session.ID
	MCPServers []session.MCPServer
	// Mounts seeds the session recipe cache (no secrets). Tokens arrive on Prompt.
	Mounts []session.MountRecipe
	// Parent, when set, makes the session a child of that session: it
	// belongs to the parent's tree, which Close and Delete act on. It is
	// not one of the parent's jobs.
	Parent session.ID
	// Specialist selects one of the agent's specialists: a model
	// specialist, or a Run func that runs on each prompt.
	Specialist string
	// State is host values for the session's user state
	// (JSON-serializable). The first step writes them into the State;
	// tools read them with CallContext.StateGet. No tokens or clients.
	// Child sessions do not inherit this map.
	State map[string]any
}

// Prompt is the input of Engine.Prompt.
type Prompt struct {
	Text        string
	UserMessage *message.Message
	// MCPServers, when non-nil, replaces the session's MCP servers from its
	// next step.
	MCPServers []session.MCPServer
	Auth       session.AuthContext
	// State is host values the turn's first step writes into the
	// session's user state. JSON-serializable values only. No tokens or
	// clients.
	State map[string]any
}

// Resume is the input of Engine.Resume: answers to parked calls, by
// interrupt id, and optional credentials.
type Resume struct {
	Responses map[string][]byte
	Auth      session.AuthContext
	// State is host values the resumed step writes into the session's
	// user state.
	State map[string]any
}

// State is a session's state as its clients and its parent see it. A
// session parked on its user stays running.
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
	// Waiting is true while the session is parked for HITL. State stays
	// running until that interrupt is resolved.
	Waiting bool
}
