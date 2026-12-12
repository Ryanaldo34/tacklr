// Package ledger is the durable record of sessions. Each session has a log:
// the result of every nondeterministic step it ran and every change to its
// State (its context window, its committed state and the runtime's own
// state), in the order its one writer appended them. The State as of any
// entry is the one the session had then: a session that crashed goes on
// from the State at its tail. A Store keeps the record; several backends
// implement it.
package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/ryanaldo34/tacklr/session"
)

var (
	// ErrNotFound is a session that is unknown, closed, or already torn
	// down.
	ErrNotFound = errors.New("session not found")
	// ErrExists is a session to create whose id is taken.
	ErrExists = errors.New("session already exists")
)

// Row is one row of a session's State: one message of the window, the
// count, one todo, the plan, one user-state key, one permission decision
// or one search rest. Kind names what it is and Key which one; only the
// engine reads Value.
type Row struct {
	Kind  string `json:"kind"`
	Key   string `json:"key,omitempty"`
	Value []byte `json:"value"`
}

// RowChange is one change a step makes to its session's State: a put of
// the row, or with Delete the removal of the row its Kind and Key name.
type RowChange struct {
	Row
	Delete bool `json:"delete,omitempty"`
}

// Kind says what an entry records.
type Kind string

// Entry is one record in a session's log. Seq numbers a session's entries
// from 1 with no gaps; the Store assigns it on Append.
type Entry struct {
	Seq   session.Seq
	Kind  Kind
	Value json.RawMessage
	// Changes are the State rows the entry's step changed. The Store keeps
	// them as the State's rows from this entry on, and State reads them
	// back; Read returns entries without them.
	Changes []RowChange
	At      time.Time
}

// Session is a session's record. Its create stores Root, Parent, Created
// and Owner; Tail and Ended are the Store's.
type Session struct {
	ID session.ID
	// Root is the session at the top of its tree: itself for a session a
	// host created, its parent's Root for a child. Sessions of one tree
	// share stored row values, and Delete removes a tree. It is required.
	Root session.ID
	// Parent is the session that started this one; empty for a session a
	// host created without one.
	Parent  session.ID
	Created time.Time
	// Tail is the Seq of the session's last entry; zero for an empty log.
	Tail session.Seq
	// Owner is the address of the process that runs the session, the one
	// that created it: it never changes, and only it appends.
	Owner string
	// Ended says the session ended: it runs no more, and Owned does not
	// list it. A Write with End sets it, for good.
	Ended bool
	// Published is the Seq through which the engine's event bus has the
	// session's events (Store.Publish); zero before any.
	Published session.Seq
}

// Write is one session's part of an Append: Entries after the tail of
// session ID's log. With Create, the Append creates the session with that
// record (its ID, Tail and Ended aside), and Entries are its log from
// Seq 1. With End, the session ended (Session.Ended).
type Write struct {
	ID      session.ID
	Create  *Session
	Entries []Entry
	End     bool
}

// Store keeps the ledger. Its methods are safe for concurrent use.
type Store interface {
	// Append makes each of writes, in order, all of them or none: it
	// creates the sessions to create, and adds each write's entries after
	// its session's tail, numbering them on from it, with the State changes
	// they carry, in order: a later entry's change to a row wins. Each
	// write names a session no other write of the batch names, and each
	// entry changes a row at most once. It returns each write's new tail,
	// in writes' order. A row value is stored once per session tree,
	// however many rows and commits hold it. It fails with
	// ErrExists when a session to create is taken, and with
	// ErrNotFound when one to add to is not there.
	Append(ctx context.Context, writes ...Write) ([]session.Seq, error)
	// Session is id's record. It fails with ErrNotFound.
	Session(ctx context.Context, id session.ID) (Session, error)
	// Read is id's entries from from through to, in order, of kinds only
	// (all kinds when kinds is empty); a to past the tail reads to the tail.
	// It fails with ErrNotFound.
	Read(ctx context.Context, id session.ID, from, to session.Seq, kinds ...Kind) ([]Entry, error)
	// State is id's State as of entry at: the newest value of each row the
	// entries through at put and did not delete, of kinds only (all kinds
	// when kinds is empty), in kind and key order; an at past the tail
	// reads as of the tail. It fails with ErrNotFound.
	State(ctx context.Context, id session.ID, at session.Seq, kinds ...string) ([]Row, error)
	// Owned is the IDs of the sessions addr owns that have not ended, in
	// ID order.
	Owned(ctx context.Context, addr string) ([]session.ID, error)
	// Publish records that the engine's event bus has session id's events
	// through through: its Published moves up to it, never down. It fails
	// with ErrNotFound.
	Publish(ctx context.Context, id session.ID, through session.Seq) error
	// Unpublished is the IDs of the sessions addr owns, ended or not,
	// whose Published is behind their Tail, in ID order.
	Unpublished(ctx context.Context, addr string) ([]session.ID, error)
	// Children is the IDs of the sessions whose parent is id, in ID order;
	// none for a session that has none or does not exist.
	Children(ctx context.Context, id session.ID) ([]session.ID, error)
	// Delete removes every session of root's tree, their logs and their
	// States. Deleting a tree that is gone is not an error.
	Delete(ctx context.Context, root session.ID) error
}
