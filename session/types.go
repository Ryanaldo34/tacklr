package session

import (
	"errors"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// SessionID is the durable agent session identifier.
type ID string

// Seq is the position of an entry in a session's log: entries are
// numbered from 1 with no gaps.
type Seq uint64

// AuthContext is the mount intent a prompt or a resume brings to its
// session: the user's folders, which hold no secret. The host's
// Credentials holds their tokens.
type AuthContext struct {
	// Bindings are this slice's mounts. A binding with an alias upserts
	// the recipe.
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
