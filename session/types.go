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

// AuthContext is credentials and mount intent a prompt or a resume brings
// to its session. Protocols map their wire auth into this type. Tokens are
// never in the session's log's entries: the engine seals them with the
// session's secrets in the write that delivers the prompt or resume.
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
