package session

import (
	"slices"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Create is a session to create.
type Create struct {
	ID         ID          `json:"id,omitempty"`
	MCPServers []MCPServer `json:"mcpServers,omitempty"`
	// Mounts are the folders the session mounts, one per alias
	// (mount.Binding.Alias); a binding with no alias is ignored.
	Mounts []mount.Binding `json:"mounts,omitempty"`
	// Parent, when set, makes the session a child of that session: it
	// belongs to the parent's tree, which Close and Delete act on. It is
	// not one of the parent's children that list_children lists.
	Parent ID `json:"parent,omitempty"`
	// Agent selects the agent host's agent the session runs; empty is its
	// default agent. The session's specialists run it too.
	Agent string `json:"agent,omitempty"`
	// Specialist selects one of the agent host's specialists, which the
	// session runs.
	Specialist string `json:"specialist,omitempty"`
	// State is host values for the session's user state
	// (JSON-serializable). The first step writes them into the State;
	// tools read them with CallContext.StateGet. No tokens or clients.
	// Child sessions do not inherit this map.
	State map[string]any `json:"state,omitempty"`
	// AutoApprove turns the session's auto-approve on: middleware made
	// with tacklr.UnlessAutoApprove runs its calls without asking. Child
	// sessions do not inherit it.
	AutoApprove bool `json:"autoApprove,omitempty"`
}

// Prompt is a prompt to a session.
type Prompt struct {
	// Number, when set, is the prompt's number in the session: 1 for its
	// first prompt. A prompt whose Number the session took is that prompt
	// delivered again, and does nothing; one past the next is refused as a
	// conflict. Zero is not checked.
	Number      int              `json:"number,omitempty"`
	Text        string           `json:"text,omitempty"`
	UserMessage *message.Message `json:"userMessage,omitempty"`
	// MCPServers, when non-nil, replaces the session's MCP servers from its
	// next step.
	MCPServers []MCPServer `json:"mcpServers,omitempty"`
	// Auth is the user's folders the session mounts from its next step.
	Auth AuthContext `json:"auth,omitzero"`
	// State is host values the turn's first step writes into the
	// session's user state. JSON-serializable values only. No tokens or
	// clients.
	State map[string]any `json:"state,omitempty"`
	// AutoApprove, when non-nil, turns the session's auto-approve on or
	// off (Create.AutoApprove) from the calls the session runs after it.
	AutoApprove *bool `json:"autoApprove,omitempty"`
	// Interrupt handles the prompt at once: the running step stops, every
	// tool call in flight or not run yet ends interrupted, and the turn
	// goes on steered by the prompt; the calls of a parked turn that wait
	// end interrupted too. Without it the prompt is queued: it steers the
	// running turn at its next model request, and the tool calls that run
	// go on.
	Interrupt bool `json:"interrupt,omitempty"`
	// StopJobs stops the session's jobs and specialists as the session
	// takes the prompt.
	StopJobs bool `json:"stopJobs,omitempty"`
}

// Interrupt is an interrupt of a session's turn.
type Interrupt struct {
	// Prompt, when set, is the Number of the prompt whose turn it
	// interrupts: after the session took a later prompt, the interrupt is
	// late, and does nothing. Zero interrupts whatever runs.
	Prompt int `json:"prompt,omitempty"`
	// Cancel ends the turn as cancelled, and drops the prompts queued for
	// it. Without it the running turn parks as interrupted: the next
	// prompt resumes it, steered by the prompt.
	Cancel bool `json:"cancel,omitempty"`
	// StopJobs stops the session's jobs and specialists.
	StopJobs bool `json:"stopJobs,omitempty"`
}

// AuthContext is the mount intent a prompt or a resume brings to its
// session: the user's folders, which hold no secret. The agent host's
// credentials hook holds their tokens.
type AuthContext struct {
	// Bindings are folders to mount by their alias (mount.Binding.Alias):
	// each replaces the session's folder of its alias. A binding with no
	// alias is ignored.
	Bindings []mount.Binding `json:"bindings,omitempty"`
	// Drop removes the session's folders by alias or provider, before
	// Bindings apply.
	Drop []string `json:"drop,omitempty"`
}

// Apply is mounts, a session's folders by alias, with a's drops, then its
// bindings; mounts is not modified.
func (a AuthContext) Apply(mounts []mount.Binding) []mount.Binding {
	out := slices.DeleteFunc(slices.Clone(mounts), func(b mount.Binding) bool {
		return slices.Contains(a.Drop, b.Alias()) || slices.Contains(a.Drop, b.Provider)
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

// Resume is the user's Answer to the ask of the call CallID, with mounts
// and state. A Resume without a CallID only brings mounts and state.
type Resume struct {
	CallID string      `json:"callId,omitempty"`
	Answer Answer      `json:"answer,omitzero"`
	Auth   AuthContext `json:"auth,omitzero"`
	// State is host values the resumed step writes into the session's
	// user state.
	State map[string]any `json:"state,omitempty"`
}

// State is a session's state as its clients and its parent see it. A
// session whose turn asks its user stays running.
type State string

// The states of a session.
const (
	Running  State = "running"
	Complete State = "complete"
	Failed   State = "failed"
)

// Status is a session's status.
type Status struct {
	ID         ID     `json:"id"`
	Parent     ID     `json:"parent,omitempty"`
	State      State  `json:"state"`
	Specialist string `json:"specialist,omitempty"`
	Result     string `json:"result,omitempty"`
	// Asks are the asks of the turn's calls that wait on their user. A
	// session whose turn asks stays running.
	Asks []Ask `json:"asks,omitempty"`
	// Expired is the user credentials the session waits for, when a step
	// or a job ended with them lapsed. It stays running.
	Expired *credential.Expired `json:"expired,omitempty"`
	// Interrupted says the user interrupted the turn: it waits for a
	// prompt, which resumes it, or a cancel. It stays running.
	Interrupted bool `json:"interrupted,omitempty"`
	// AutoApprove is the session's auto-approve.
	AutoApprove bool `json:"autoApprove,omitempty"`
}
