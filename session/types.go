package session

// ID is a session's durable identifier.
type ID string

// Seq is the position of an entry in a session's log: entries are
// numbered from 1 with no gaps.
type Seq uint64
