// Package ledger is the durable record of sessions. Each session has a log:
// the result of every nondeterministic step it ran and every change to its
// State (its context window, its committed state and the runtime's own
// state), in the order its one writer appended them. The State as of any
// entry is the one the session had then: a session that crashed goes on
// from the State at its tail, and a fork runs the next step on the State at
// an earlier entry. A Store keeps the record; several backends implement it.
package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"time"

	"github.com/ryanaldo34/tacklr/session"
)

// Hash is a SHA-256 digest.
type Hash [sha256.Size]byte

// HashOf is the hash of data.
func HashOf(data []byte) Hash { return sha256.Sum256(data) }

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
	Changes []session.RowChange
	// Secrets, when non-nil, replaces the session's sealed credentials
	// (Session.Secrets) as of this entry; an empty one clears them. Read
	// returns entries without them.
	Secrets []byte
	At      time.Time
}

// Session is a session's record. Its create stores ID, Root, Parent,
// Created, Owner and Secrets; Tail is the Store's.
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
	// Secrets are the session's credentials, sealed: the Store keeps the
	// bytes and never reads them.
	Secrets []byte
}

// Write is one session's part of an Append: Entries after the tail of
// Session.ID's log. With Create, the Append creates the session with the
// record Session (its Tail aside), and Entries are its log from Seq 1.
type Write struct {
	Session Session
	Create  bool
	Entries []Entry
}

// Store keeps the ledger. Its methods are safe for concurrent use.
type Store interface {
	// Append makes each of writes, in order, all of them or none: it
	// creates the sessions to create, and adds each write's entries after
	// its session's tail, numbering them on from it, with the State changes
	// and the secrets they carry. It returns each write's new tail, in
	// writes' order. A row value is stored once per session tree, however
	// many rows and commits hold it. It fails with session.ErrExists when a
	// session to create is taken, and with session.ErrNotFound when one to
	// add to is not there.
	Append(ctx context.Context, writes ...Write) ([]session.Seq, error)
	// Session is id's record. It fails with session.ErrNotFound.
	Session(ctx context.Context, id session.ID) (Session, error)
	// Read is id's entries from from through to, in order, of kinds only
	// (all kinds when kinds is empty); a to past the tail reads to the tail.
	// It fails with session.ErrNotFound.
	Read(ctx context.Context, id session.ID, from, to session.Seq, kinds ...Kind) ([]Entry, error)
	// State is id's State as of entry at: the newest value of each row the
	// entries through at put and did not delete, in kind and key order. It
	// fails with session.ErrNotFound.
	State(ctx context.Context, id session.ID, at session.Seq) ([]session.Row, error)
	// Owned is the IDs of the sessions addr owns, in ID order.
	Owned(ctx context.Context, addr string) ([]session.ID, error)
	// Children is the IDs of the sessions whose parent is id, in ID order;
	// none for a session that has none or does not exist.
	Children(ctx context.Context, id session.ID) ([]session.ID, error)
	// Delete removes every session of root's tree, their logs and their
	// States. Deleting a tree that is gone is not an error.
	Delete(ctx context.Context, root session.ID) error
}
