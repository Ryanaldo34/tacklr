package brain

import (
	"cmp"
	"context"
	"iter"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// Indexed is an object and the text the engine chose to represent it in
// search (entity text for a record, parent-prefixed text for a part). A
// backend indexes Text its own way: lexical, embedded with its own
// Embedder, or both. Empty Text is not indexed.
type Indexed struct {
	Object
	Text string
}

// Tree is an object read with its family in one call: a record with its
// parts, or a part with its record and that record's parts.
type Tree struct {
	Object Object
	// Parent is a part's record; nil for a record.
	Parent *Object
	// Parts are the record's parts the PartQuery picked, by PartKey; for a
	// part, its record's, itself included.
	Parts []Object
	// Total is how many parts the PartQuery reaches before its Limit.
	Total int
}

// PartQuery picks the parts GetTree reads with an object: the parts of its
// record (the object, or a part's parent) that pass Filters, by PartKey.
type PartQuery struct {
	Filters FilterPlan
	// After, when set, keeps the parts past this key.
	After *PartKey
	// Around, when positive and the object is a part, keeps the parts whose
	// position is at most Around from the object's.
	Around int
	// Limit is the most parts read; not positive reads every part.
	Limit int
}

// PartKey orders a record's parts: by position (none is 0), then id.
type PartKey struct {
	Position int       `json:"position"`
	ID       uuid.UUID `json:"id"`
}

func (k PartKey) compare(o PartKey) int {
	return cmp.Or(cmp.Compare(k.Position, o.Position), cmpUUID(k.ID, o.ID))
}

func (o Object) key() PartKey {
	return PartKey{Position: o.position(), ID: o.ID}
}

// RecordSearch is one search over a store's records and their parts.
type RecordSearch struct {
	Query string
	// Filters apply to the record a row belongs to: a part matches when its
	// parent does.
	Filters FilterPlan
	// Exact asks for literal matching only: no semantic channel, and an
	// exact title match ranks first.
	Exact bool
	// Within, when set, keeps only the parts of that record.
	Within uuid.UUID
	// IDs, when set, keeps only these records and their parts.
	IDs   []uuid.UUID
	Limit int
	// Now is the time hits age against (Ranking).
	Now time.Time
}

// Store is the knowledge store Engine runs on: the source of truth for
// objects and the search over records and their parts. A backend owns its
// retrieval: its Embedder, channels, ranking and fusion, filters, and the
// scope rules below. MemoryStore and brain/postgres.Store implement it, and
// brain/storetest is the contract a store must pass. A backend without a
// feature returns ErrUnsupported from that method.
//
// Engine is the only caller, and validates every call first: the scope's
// namespace is valid, an object has an id, a kind and a namespace inside the
// scope, and a tree's parts have unique ids, their ParentID, Position,
// namespace and readers. A store writes what arrives and checks only what
// needs its rows.
//
// Reads return only rows the scope can read (Scope.CanRead) that are not
// soft-deleted, and omit the rest as if missing.
//
// A write to an id held by a row the scope cannot read changes nothing and
// returns ErrNotFound, so one tenant never overwrites another tenant's row
// by reusing its id.
type Store interface {
	Get(ctx context.Context, scope Scope, id uuid.UUID) (Object, error)
	// GetMany returns the objects for ids in the same order, omitting ids
	// it cannot return.
	GetMany(ctx context.Context, scope Scope, ids []uuid.UUID) ([]Object, error)
	// GetTree returns the object id names with its family in one read: a
	// part's record, and the parts q picks.
	GetTree(ctx context.Context, scope Scope, id uuid.UUID, q PartQuery) (Tree, error)
	// GetByPath returns a live object whose PropVFSPath property is path.
	GetByPath(ctx context.Context, scope Scope, path string) (Object, error)

	// Put stores obj, indexes its Text, and returns the stored object. An
	// embedding failure fails the Put.
	Put(ctx context.Context, scope Scope, obj Indexed) (Object, error)
	// PutTree upserts parent and makes parts its only parts, in one atomic
	// commit: until then reads see the previous parts, and a failure leaves
	// them. A part whose id is live keeps its row and index, so only new
	// parts are indexed, and memory stays bounded whatever the number of
	// parts (Embedding.EmbedBatches is a pipeline for this). When another
	// PutTree of the same parent commits first, PutTree returns ErrConflict
	// and changes nothing. It returns the stored parent.
	PutTree(ctx context.Context, scope Scope, parent Indexed, parts iter.Seq2[Indexed, error]) (Object, error)
	// SoftDelete marks id and its parts deleted at deletedAt.
	SoftDelete(ctx context.Context, scope Scope, id uuid.UUID, deletedAt time.Time) error
	// PurgeDeleted removes the objects under scope soft-deleted before
	// cutoff, and those saved under a session (a namespace with the
	// SessionTailName attr) last updated before it, and returns how many it
	// removed. Readers and sessions do not limit it.
	PurgeDeleted(ctx context.Context, scope Scope, before time.Time) (int, error)
	// Erase removes every object under scope and returns the ids of the
	// records it removed. Readers and sessions do not limit it.
	Erase(ctx context.Context, scope Scope) ([]uuid.UUID, error)

	// Search ranks records and parts (a part's hit carries ParentID) best
	// first, at most q.Limit, over the channels the store chooses. A hit
	// carries its title, and a part's its content. An empty Query lists the
	// ids of the records Filters match, newest first (no parts).
	Search(ctx context.Context, scope Scope, q RecordSearch) ([]ScoredID, error)

	// ListKinds and PutKind are the durable kind registry: PersistKinds
	// writes it, and a host passes what ListKinds returns, sorted by kind,
	// to WithKinds.
	ListKinds(ctx context.Context) ([]knowledge.KindSpec, error)
	PutKind(ctx context.Context, k knowledge.KindSpec) error
}
