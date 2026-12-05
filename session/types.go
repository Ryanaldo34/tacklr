package session

import (
	"errors"
	"maps"
	"slices"

	"github.com/ryanaldo34/tacklr/vfs/mount"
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
// SealedSecrets before the work item runs.
type AuthContext struct {
	// Bindings are this slice's mounts and/or provider tokens. A binding with
	// an alias upserts the recipe. A binding with only provider+token refreshes
	// every cached recipe for that provider.
	Bindings []mount.Binding `json:"bindings,omitempty"`
	// Drop removes cached recipes by alias or provider. Applied before Bindings.
	Drop []string `json:"drop,omitempty"`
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

var (
	// ErrNotFound is a session that is unknown, closed, or already torn down.
	ErrNotFound = errors.New("session not found")
	// ErrExists is CreateSession with an id that is already live.
	ErrExists = errors.New("session already exists")
	// ErrInvalid is a request refused before it reaches a session: state
	// JSON cannot hold.
	ErrInvalid = errors.New("invalid session request")
)

// WithoutSecrets returns a copy with Credential Token and ExpiresAt cleared.
// Binding metadata (provider, alias, params, writable) is kept. The input is
// not modified.
func (a AuthContext) WithoutSecrets() AuthContext {
	out := AuthContext{Drop: slices.Clone(a.Drop), Bindings: slices.Clone(a.Bindings)}
	for i := range out.Bindings {
		out.Bindings[i].Params = maps.Clone(out.Bindings[i].Params)
		out.Bindings[i].Auth = mount.Credential{}
	}
	return out
}

// ErrModelRefused, ErrMaxTokens and ErrContextLength are why a turn ended
// that a client acts on (a refusal, the token limit); its error event names
// them.
var (
	ErrModelRefused error = &failure{kind: FailRefused, text: "model refused"}
	ErrMaxTokens    error = &failure{kind: FailMaxTokens, text: "max tokens reached"}
	// ErrContextLength is a request the provider refused because it is over
	// the model's context window. It is also ErrMaxTokens.
	ErrContextLength error = &failure{kind: FailContextLength, text: "max tokens reached: the request is over the context window"}
)
