package session

import "errors"

// ID is a session's durable identifier.
type ID string

// Seq is the position of an entry in a session's log: entries are
// numbered from 1 with no gaps.
type Seq uint64

var (
	// ErrNotFound is a session that is unknown, closed, or already torn down.
	ErrNotFound = errors.New("session not found")
	// ErrExists is CreateSession with an id that is already live.
	ErrExists = errors.New("session already exists")
)
