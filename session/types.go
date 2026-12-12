// Package session is the host API's contract, which apps, agent hosts
// and the engine share: the commands a session takes, the events and the
// status it gives, and the names they use. It is data and the validation
// both sides agree on, and imports only the other contract packages
// (message, vfs/mount).
package session

// ID is a session's durable identifier.
type ID string

// Seq is the position of an entry in a session's log: entries are
// numbered from 1 with no gaps.
type Seq uint64
