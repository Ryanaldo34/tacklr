// Package ledger is the durable record of sessions. Each session has a log:
// the result of every nondeterministic step it ran and every change to its
// checkpoint (its context window and committed state), in the order its one
// writer appended them. A replay of the log gets each step's recorded result
// instead of running it again, so a session that crashed goes on from its
// last entry, and the checkpoint at any entry is the one the session had
// then. A Store keeps the record; several backends implement it.
package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"

	"github.com/ryanaldo34/tacklr/session"
)

// Hash is a SHA-256 digest.
type Hash [sha256.Size]byte

// HashOf is the hash of data.
func HashOf(data []byte) Hash { return sha256.Sum256(data) }

// Token fences a session's owner: each Acquire raises it, and an Append
// must carry the current one, so a process that lost the session can no
// longer write to it.
type Token uint64

// Kind says what an entry records.
type Kind string

// KindCommit is the entry of a commit: its Changes are the checkpoint rows
// the commit put and deleted.
const KindCommit Kind = "commit"

// Entry is one record in a session's log. Seq numbers a session's entries
// from 1 with no gaps; the Store assigns it on Append.
type Entry struct {
	Seq   session.Seq
	Kind  Kind
	Value json.RawMessage
	// Changes are the checkpoint rows the entry commits. The Store keeps
	// them as the checkpoint's rows from this entry on, and Checkpoint reads
	// them back; Read and Last return entries without them.
	Changes []session.CheckpointChange
	// Agent is the digest of the agent configuration (system prompt, model,
	// tools) whose step produced the entry.
	Agent Hash
	At    time.Time
}

// Session is a session's record. Create stores ID, Root, Identity, Agent,
// Created and Owner.Addr; Tail and Owner.Token are the Store's.
type Session struct {
	ID session.ID
	// Root is the session at the top of its tree: itself for a session a
	// host created, its parent's Root for a child. Sessions of one tree
	// share stored row values, and Delete removes a tree. It is required.
	Root session.ID
	session.Identity
	Agent   Hash
	Created time.Time
	// Tail is the Seq of the session's last entry; zero for an empty log.
	Tail  session.Seq
	Owner Owner
}

// Owner is the process that runs a session: its address and the token its
// appends carry. A session nobody has acquired has a zero Owner.
type Owner struct {
	Addr  string
	Token Token
}

var (
	// ErrConflict is an Append whose expected tail is not the log's: read
	// the log again from its tail.
	ErrConflict = errors.New("ledger: the log is past the expected tail")
	// ErrFenced is a token that is no longer the session's: another process
	// acquired it, so stop running the session.
	ErrFenced = errors.New("ledger: the session has a newer owner")
)

// Store keeps the ledger. Its methods are safe for concurrent use.
type Store interface {
	// Create stores a new session owned by s.Owner.Addr with token 1, and
	// entries as its log from Seq 1, all of it or none. It fails with
	// session.ErrExists when the ID is taken.
	Create(ctx context.Context, s Session, entries []Entry) error
	// Session is id's record. It fails with session.ErrNotFound.
	Session(ctx context.Context, id session.ID) (Session, error)
	// Append adds entries after tail, numbering them from tail+1, with the
	// checkpoint changes they carry, all of them or none. A row value is
	// stored once per session tree, however many rows and commits hold it.
	// It fails with session.ErrNotFound, with ErrFenced when tok is not the
	// session's token, and with ErrConflict when tail is not the log's tail.
	Append(ctx context.Context, id session.ID, tok Token, tail session.Seq, entries []Entry) error
	// Read is id's entries from from through to, in order, of kinds only
	// (all kinds when kinds is empty); a to past the tail reads to the tail.
	// It fails with session.ErrNotFound.
	Read(ctx context.Context, id session.ID, from, to session.Seq, kinds ...Kind) ([]Entry, error)
	// Last is id's last entry of kind; a zero Entry when it has none. It
	// fails with session.ErrNotFound.
	Last(ctx context.Context, id session.ID, kind Kind) (Entry, error)
	// From is id's entries from its last entry of kind through its tail, in
	// order; all of them when it has none of kind. It fails with
	// session.ErrNotFound.
	From(ctx context.Context, id session.ID, kind Kind) ([]Entry, error)
	// Checkpoint is id's checkpoint as of entry at: the newest value of each
	// row the entries through at put and did not delete, in kind and key
	// order. It fails with session.ErrNotFound.
	Checkpoint(ctx context.Context, id session.ID, at session.Seq) ([]session.CheckpointEntry, error)
	// Acquire makes addr id's owner when the session's token is expect, and
	// returns its new token. It fails with session.ErrNotFound, and with
	// ErrFenced when another process acquired the session first.
	Acquire(ctx context.Context, id session.ID, addr string, expect Token) (Token, error)
	// Owned is the IDs of the sessions addr owns, in ID order.
	Owned(ctx context.Context, addr string) ([]session.ID, error)
	// Children is the IDs of the sessions whose parent is id, in ID order;
	// none for a session that has none or does not exist.
	Children(ctx context.Context, id session.ID) ([]session.ID, error)
	// Delete removes every session of root's tree, their logs and their
	// checkpoints. Deleting a tree that is gone is not an error.
	Delete(ctx context.Context, root session.ID) error
}
