package engine

import (
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// wakeKind is the kind of a wake of a session's mailbox. A prompt or
// resume is also the kind of the turn's span.
type wakeKind string

const (
	wakePrompt wakeKind = "prompt"
	wakeResume wakeKind = "resume"
	wakeCancel wakeKind = "cancel"
	wakeClose  wakeKind = "close"
	// wakeJob is a job's or a specialist's end: its result.
	wakeJob wakeKind = "job"
	// wakeRenewed is the host's word that it renewed credentials
	// (Engine.Renewed).
	wakeRenewed wakeKind = "renewed"
	// wakeLapsed is a job whose credentials lapsed: it waits for them.
	wakeLapsed wakeKind = "lapsed"
)

// wake is one mailbox event. Job is set when Kind is wakeJob, and names
// the job when it is wakeLapsed, with Expired; Renewed is set when it is
// wakeRenewed. Trace is the trace context of the request that sent it
// (the client's span), so the turn it starts or resumes is part of that
// request's trace.
type wake struct {
	Kind    wakeKind          `json:"kind"`
	Prompt  Prompt            `json:"prompt,omitzero"`
	Resume  Resume            `json:"resume,omitzero"`
	Job     tacklr.JobEnd     `json:"job,omitzero"`
	Renewed []string          `json:"renewed,omitempty"`
	Expired *mount.Expired    `json:"expired,omitempty"`
	Trace   telemetry.Carrier `json:"trace,omitempty"`
}

// identity is who a session is and what it mounts. Its mounts hold no
// credentials: the host's Credentials gives them.
type identity struct {
	// Specialist is the agent's specialist the session runs; empty runs
	// the agent.
	Specialist string `json:"specialist,omitempty"`
	// Parent is the session the session is a child of: it closes with it.
	Parent session.ID `json:"parent,omitempty"`
	// Mounts are the folders the session mounts on each step, one per
	// alias (mount.Binding.Alias).
	Mounts []mount.Binding `json:"mounts,omitempty"`
	// Task says the session is a specialist a call started: it runs its
	// first prompt, its task, then ends, and its parent gets how it ended.
	Task bool `json:"task,omitempty"`
}

// CreateSession is the input of Engine.CreateSession.
type CreateSession struct {
	SessionID  session.ID
	MCPServers []session.MCPServer
	// Mounts are the folders the session mounts, one per alias
	// (mount.Binding.Alias); a binding with no alias is ignored.
	Mounts []mount.Binding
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
	Text        string           `json:"text,omitempty"`
	UserMessage *message.Message `json:"userMessage,omitempty"`
	// MCPServers, when non-nil, replaces the session's MCP servers from its
	// next step.
	MCPServers []session.MCPServer `json:"mcpServers,omitempty"`
	// Auth is the user's folders the session mounts from its next step.
	Auth AuthContext `json:"auth,omitzero"`
	// State is host values the turn's first step writes into the
	// session's user state. JSON-serializable values only. No tokens or
	// clients.
	State map[string]any `json:"state,omitempty"`
	// AutoApprove, when non-nil, turns the session's auto-approve on or
	// off (CreateSession.AutoApprove) from the calls the session runs
	// after it.
	AutoApprove *bool `json:"autoApprove,omitempty"`
}

// AuthContext is the mount intent a prompt or a resume brings to its
// session: the user's folders, which hold no secret. The host's
// Credentials holds their tokens.
type AuthContext struct {
	// Bindings are folders to mount by their alias (mount.Binding.Alias):
	// each replaces the session's folder of its alias. A binding with no
	// alias is ignored.
	Bindings []mount.Binding `json:"bindings,omitempty"`
	// Drop removes the session's folders by alias or provider, before
	// Bindings apply.
	Drop []string `json:"drop,omitempty"`
}

// apply is mounts, a session's folders by alias, with a's drops, then its
// bindings; mounts is not modified.
func (a AuthContext) apply(mounts []mount.Binding) []mount.Binding {
	out := slices.DeleteFunc(slices.Clone(mounts), func(b mount.Binding) bool {
		return slices.ContainsFunc(a.Drop, func(d string) bool {
			d = strings.TrimSpace(d)
			return b.Alias() == d || b.Provider == d
		})
	})
	for _, b := range a.Bindings {
		alias := b.Alias()
		if alias == "" {
			continue
		}
		if i := slices.IndexFunc(out, func(m mount.Binding) bool { return m.Alias() == alias }); i >= 0 {
			out[i] = b
		} else {
			out = append(out, b)
		}
	}
	return out
}

// Resume is the input of Engine.Resume: the user's Answer to the ask of
// the call CallID, mounts and state. A Resume without a CallID only
// brings mounts and state.
type Resume struct {
	CallID string         `json:"callId,omitempty"`
	Answer session.Answer `json:"answer,omitzero"`
	Auth   AuthContext    `json:"auth,omitzero"`
	// State is host values the resumed step writes into the session's
	// user state.
	State map[string]any `json:"state,omitempty"`
}

// State is a session's state as its clients and its parent see it. A
// session whose turn asks its user stays running.
type State string

const (
	Running  State = "running"
	Complete State = "complete"
	Failed   State = "failed"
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
