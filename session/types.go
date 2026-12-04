package session

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ryanaldo34/tacklr/vfs/mount"

	"github.com/ryanaldo34/tacklr/message"
)

// SessionID is the durable agent session identifier.
type ID string

// Seq is the position of an entry in a session's log: entries are
// numbered from 1 with no gaps.
type Seq uint64

// AuthContext is credentials and mount intent for one work item (Prompt, Resume,
// or a child session). Protocols map their wire auth into this type.
// Autonomous hosts set it on the payload that queues the work. Tokens are not
// stored in the snapshot or the durable history. The runtime writes them to
// SecretStorage before the work item runs.
type AuthContext struct {
	// Bindings are this slice's mounts and/or provider tokens. A binding with
	// an alias upserts the recipe. A binding with only provider+token refreshes
	// every cached recipe for that provider.
	Bindings []mount.Binding `json:"bindings,omitempty"`
	// Drop removes cached recipes by alias or provider. Applied before Bindings.
	Drop []string `json:"drop,omitempty"`
}

// Identity is who a session is and what it mounts. The session's runtime
// holds it and builds each turn's harness from it. Its mounts hold no
// credentials: each turn applies its own.
type Identity struct {
	Specialist string
	// Worker, when set, means this session is a named JobHandler child.
	Worker string
	Parent ID
	Mounts []MountRecipe
	// Task says the session runs its first prompt, its task, then ends: a
	// child a tool started. Its runtime puts the task first in its mailbox.
	Task bool `json:",omitempty"`
}

// MountRecipe is secret-free VFS context remembered across turns.
// It records where a mount came from (provider, alias, backend ids). File
// contents are never stored; providers lazy-load on open/read.
type MountRecipe struct {
	Provider  string            `json:"provider"`
	Alias     string            `json:"alias"`
	Params    map[string]string `json:"params,omitempty"`
	SourceIDs []string          `json:"sourceIds,omitempty"`
	Writable  bool              `json:"writable,omitempty"`
}

// CreateSession is the typed input for Runtime.CreateSession.
type CreateSession struct {
	SessionID  ID
	MCPServers []MCPServer
	// Mounts seeds the session recipe cache (no secrets). Tokens arrive on Prompt.
	Mounts []MountRecipe
	// Parent, when set, makes this a child session of that parent. The child
	// reuses the same wait loop. Empty MCPServers/Mounts inherit from parent.
	Parent ID
	// Specialist selects an assistant on the agent's Specialists list.
	// Required with Parent for spawn_specialist children.
	Specialist string
	// Worker selects a named job handler. Exclusive with Specialist.
	// The child session runs that handler instead of a model.
	Worker string
	// State is host values for the session's user state
	// (JSON-serializable). The first step writes them into the checkpoint;
	// tools read them with CallContext.StateGet. No tokens or clients.
	// Child sessions do not inherit this map.
	State map[string]any
}

// Validate reports a session no runtime can create: one that is both a
// specialist and a worker (ErrInvalid).
func (req CreateSession) Validate() error {
	if req.Worker != "" && req.Specialist != "" {
		return fmt.Errorf("%w: specialist and worker are exclusive", ErrInvalid)
	}
	return nil
}

// Prompt is the typed input for Runtime.Prompt.
type Prompt struct {
	Text        string
	UserMessage *message.Message
	// MCPServers, when non-nil, replaces session-scoped MCP configs for this turn.
	MCPServers []MCPServer
	Auth       AuthContext
	// State is host values the turn's first step writes into the
	// session's user state. JSON-serializable values only. No tokens or
	// clients.
	State map[string]any
}

// Resume is the typed input for Runtime.Resume (HITL answer plus optional auth).
type Resume struct {
	Responses map[string][]byte
	Auth      AuthContext
	// State is host values the resumed step writes into the session's
	// user state.
	State map[string]any
}

// SessionState is parent-facing session/job state. Child HITL does not change
// this from running until the interrupt is resolved and the child completes,
// fails, or is cancelled.
type State string

const (
	Running  State = "running"
	Complete State = "complete"
	Failed   State = "failed"
	Unknown  State = "unknown"
)

const (
	// SessionKindSpecialist is Status.Kind for spawn_specialist children.
	KindSpecialist = "specialist"
	// SessionKindWorker is Status.Kind for a named job-handler child.
	KindWorker = "worker"
)

// SessionStatus is a value type returned by Runtime.Status. Not an interface.
type Status struct {
	ID         ID
	Parent     ID
	State      State
	Specialist string
	Kind       string
	Result     string
	// Waiting is true while the session is parked for HITL. Parent-facing
	// State stays running until that interrupt is resolved.
	Waiting bool
}

var (
	// ErrNotFound is a session that is unknown, closed, or already torn down.
	ErrNotFound = errors.New("session not found")
	// ErrExists is CreateSession with an id that is already live.
	ErrExists = errors.New("session already exists")
	// ErrInvalid is a request a Client rejects before it reaches a session:
	// state JSON cannot hold, or a specialist and a worker together.
	ErrInvalid = errors.New("invalid session request")
)

// WithoutSecrets returns a copy with Credential Token and ExpiresAt cleared.
// Binding metadata (provider, alias, params, writable) is kept. The input is
// not modified.
func (a AuthContext) WithoutSecrets() AuthContext {
	out := cloneAuth(a)
	for i := range out.Bindings {
		out.Bindings[i].Auth = mount.Credential{}
	}
	return out
}

func cloneAuth(a AuthContext) AuthContext {
	out := AuthContext{Drop: slices.Clone(a.Drop)}
	if len(a.Bindings) == 0 {
		return out
	}
	out.Bindings = make([]mount.Binding, len(a.Bindings))
	for i, b := range a.Bindings {
		b.Params = maps.Clone(b.Params)
		out.Bindings[i] = b
	}
	return out
}

// ErrModelRefused, ErrMaxTokens and ErrContextLength are why a turn ended
// that a client acts on (a refusal, the token limit); its error event names
// them.
var (
	ErrModelRefused = errors.New("model refused")
	ErrMaxTokens    = errors.New("max tokens reached")
	// ErrContextLength is a request the provider refused because it is over
	// the model's context window. It is also ErrMaxTokens.
	ErrContextLength = fmt.Errorf("%w: the request is over the context window", ErrMaxTokens)
)
