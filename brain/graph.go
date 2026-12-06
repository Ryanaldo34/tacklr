package brain

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// EdgeMeta is optional metadata on a non-containment relationship (why/how/when linked).
// Kept short and relational — full bodies stay on objects in the Store.
type EdgeMeta struct {
	Note       string     `json:"note,omitempty"`
	Status     string     `json:"status,omitempty"`     // e.g. active, resolved
	Role       string     `json:"role,omitempty"`       // e.g. primary buyer vs cc
	Confidence float64    `json:"confidence,omitempty"` // 0 means unset; otherwise typically (0,1]
	EvidenceID *uuid.UUID `json:"evidence_id,omitempty"`
	CreatedAt  time.Time  `json:"created_at,omitempty"`
	UpdatedAt  time.Time  `json:"updated_at,omitempty"`
}

// Edge directions, as seen from the object a walk leaves.
const (
	DirectionOut  = "out"
	DirectionIn   = "in"
	DirectionBoth = "both"
)

// EdgeFilter keeps the edges a walk follows. Each set field must match; the
// zero filter follows every edge.
type EdgeFilter struct {
	Status        string    `json:"status,omitempty"`
	Role          string    `json:"role,omitempty"`
	MinConfidence float64   `json:"min_confidence,omitempty"`
	UpdatedAfter  time.Time `json:"updated_after,omitzero"` // the edge's UpdatedAt is at or after it
}

// Walk is a breadth-first walk of the graph from ObjectID: up to MaxHops
// edges of Relations in Direction that pass Edges. A node the scope cannot
// read is neither returned nor walked through.
type Walk struct {
	ObjectID  uuid.UUID
	Relations []string // edge labels to follow; empty follows every relation
	Direction string   // DirectionOut, DirectionIn or DirectionBoth (the default)
	MaxHops   int
	Edges     EdgeFilter
	// FrontierK is the most objects of one hop the next hop starts from: the
	// first FrontierK by object id. A hop that reaches more is truncated.
	FrontierK int
}

// NeighborhoodQuery asks for one page of the objects a walk reaches.
type NeighborhoodQuery struct {
	Walk
	// Filters apply to the objects returned, before the limit. The walk
	// still goes through objects that fail them.
	Filters FilterPlan
	// After is the Next of the previous page; empty starts the walk.
	After string
	Limit int
	// Count asks for NeighborPage.Counts.
	Count bool
}

// NeighborPage is one page of a walk.
type NeighborPage struct {
	Neighbors []GraphNeighbor
	// Next continues the walk after this page; empty when it is done.
	Next string
	// Counts is what the whole walk reaches that passes the filters, when
	// the query asked for it.
	Counts *Counts
	// Truncated reports a hop that reached more than FrontierK objects, so
	// the walk's later hops did not start from all of them.
	Truncated bool
}

// Counts are the objects a walk reaches. Total counts each object once;
// ByRelation counts each object under every relation that reached it at
// its depth, so the values can sum to more than Total.
type Counts struct {
	Total      int            `json:"total"`
	ByRelation map[string]int `json:"by_relation,omitempty"`
}

// Reached is every object a walk reaches, at most FrontierK per hop.
type Reached struct {
	IDs       []uuid.UUID
	Truncated bool // a hop reached more than FrontierK objects
}

// GraphNeighbor is one object a neighborhood walk reached.
type GraphNeighbor struct {
	ObjectID     uuid.UUID
	SourceID     uuid.UUID // the object the edge was followed from
	RelationType string
	Direction    string // DirectionOut or DirectionIn, from SourceID
	Depth        int    // hops from the walk's start
	Meta         EdgeMeta
}

// WalkCursor is the key of one row of a walk: its depth, its node's
// creation time in Unix milliseconds, and its object id. Neither ever
// changes, so NeighborPage.Next, a cursor's String, holds across pages.
type WalkCursor struct {
	Depth   int       `json:"d"`
	Created int64     `json:"c"`
	ID      uuid.UUID `json:"id"`
}

// ParseWalkCursor reads NeighborhoodQuery.After. Empty is the start of the
// walk: depth 1, before every row.
func ParseWalkCursor(after string) (WalkCursor, error) {
	if after == "" {
		return WalkCursor{Depth: 1}, nil
	}
	var c WalkCursor
	if err := json.Unmarshal([]byte(after), &c); err != nil || c.Depth < 1 {
		return WalkCursor{}, fmt.Errorf("%w: walk cursor %q", ErrInvalid, after)
	}
	return c, nil
}

// String encodes c for NeighborPage.Next.
func (c WalkCursor) String() string {
	b, _ := json.Marshal(c)
	return string(b)
}

// Compare orders rows as a walk pages them: by depth, then the newest node
// first, then object id.
func (c WalkCursor) Compare(o WalkCursor) int {
	return cmp.Or(cmp.Compare(c.Depth, o.Depth), cmp.Compare(o.Created, c.Created), cmpUUID(c.ID, o.ID))
}

// WalkRow is one row of a walk in WalkCursor order.
type WalkRow struct {
	Key      WalkCursor
	Neighbor GraphNeighbor
}

// CutWalk is the first limit rows' neighbors and, when rows has more, the
// Next that continues after them.
func CutWalk(rows []WalkRow, limit int) ([]GraphNeighbor, string) {
	var out []GraphNeighbor
	for _, r := range rows[:min(len(rows), limit)] {
		out = append(out, r.Neighbor)
	}
	if len(rows) > limit {
		return out, rows[limit-1].Key.String()
	}
	return out, ""
}

// FirstEdge is the edge a walk reports a node with, among the edges that
// reached it: the first relation in rels (by name past them), outbound
// first, then the smallest source id.
func FirstEdge(edges []GraphNeighbor, rels []string) GraphNeighbor {
	rank := func(n GraphNeighbor) int {
		if i := slices.Index(rels, n.RelationType); i >= 0 {
			return i
		}
		return len(rels)
	}
	return slices.MinFunc(edges, func(a, b GraphNeighbor) int {
		return cmp.Or(cmp.Compare(rank(a), rank(b)), strings.Compare(a.RelationType, b.RelationType),
			-strings.Compare(a.Direction, b.Direction), cmpUUID(a.SourceID, b.SourceID))
	})
}

// GraphEdge is one directed, labeled non-containment edge.
type GraphEdge struct {
	// Namespace is the edge's own (its source object's), which edge search
	// filters on.
	Namespace    Namespace
	From, To     uuid.UUID
	RelationType string
	Meta         EdgeMeta
}

// ObjectSearch is one entity search over a graph's nodes. Only nodes the
// scope can read rank.
type ObjectSearch struct {
	Query string
	// Filters apply before ranking, so a node that fails them takes no
	// slot.
	Filters FilterPlan
	// IDs, when set, ranks only these objects.
	IDs   []uuid.UUID
	Limit int
	// Now is the time hits age against (Ranking).
	Now time.Time
}

// LinkSearch is one edge search. Query matches the edge note. Only an edge
// the scope's namespace covers whose two ends the scope can read ranks.
type LinkSearch struct {
	// RelationType names one relation; empty searches every relation the
	// graph indexes.
	RelationType string
	Query        string
	Limit        int
	// Now is the time hits age against (Ranking).
	Now time.Time
}

// EdgeSearchHit is one graph edge search result (endpoints + meta + score).
type EdgeSearchHit struct {
	FromID       uuid.UUID
	ToID         uuid.UUID
	RelationType string
	Meta         EdgeMeta
	Score        float64
}

// Graph is the knowledge graph Engine links and walks objects in (WithGraph):
// a node per first-class object and labeled edges between them. A backend owns its
// retrieval: its Embedder (node text and edge notes), channels, ranking and
// fusion, filters, and the scope and readers rules. helixgraph implements
// it, and storetest.RunGraph is the contract a graph must pass. A backend
// without a feature returns ErrUnsupported from that method.
//
// Engine validates and normalizes every call first: ids are set, the
// namespace is valid, relations are trimmed and unique, the direction is a
// Direction constant, and limits and depths are positive. Engine also
// hydrates every result from the Store, the source of truth.
type Graph interface {
	// Put upserts the node of a record, indexes its Text, and keeps the
	// node's edges. The node holds what the backend needs to rank and
	// filter: namespace, readers, kind, title, times, properties.
	Put(ctx context.Context, obj Indexed) error
	// Remove drops the node and its edges.
	Remove(ctx context.Context, id uuid.UUID) error
	// Erase drops every node scope's namespace covers, whatever its readers,
	// in one step. It is idempotent, so Engine runs it before the store's
	// erase and a retry finishes an erase that failed part way.
	Erase(ctx context.Context, scope Scope) error
	// Link creates or replaces the edge e.From→e.To with e.RelationType and
	// indexes its note. Both nodes must exist (ErrNotFound otherwise).
	Link(ctx context.Context, e GraphEdge) error
	// Unlink drops the edge from→to with rel (a missing edge succeeds).
	Unlink(ctx context.Context, from, to uuid.UUID, rel string) error

	// FindObjects returns the readable nodes that pass q.Filters, best
	// first, at most q.Limit.
	FindObjects(ctx context.Context, scope Scope, q ObjectSearch) ([]ScoredID, error)
	// FindLinks returns the readable edges of q.RelationType (every indexed
	// relation when it is empty), best first, at most q.Limit.
	FindLinks(ctx context.Context, scope Scope, q LinkSearch) ([]EdgeSearchHit, error)
	// Neighborhood returns one page of the walk q describes, at most
	// q.Limit objects that pass q.Filters. Each object appears once, at its
	// smallest depth, with one edge that reached it (the first relation in
	// request order, then outbound first); the start never appears. Pages
	// are ordered by depth, then the newest object first (CreatedAt), then
	// object id, and Next continues after the last key, which never
	// changes: an object written between pages appears only if its key
	// falls after the page, and no other object repeats or is skipped.
	Neighborhood(ctx context.Context, scope Scope, q NeighborhoodQuery) (NeighborPage, error)
	// Reach returns every object the walk reaches, at most FrontierK of
	// each hop, so a search can rank within them.
	Reach(ctx context.Context, scope Scope, w Walk) (Reached, error)
}

// isContainment reports whether rel names containment (contains / part_of).
func isContainment(rel string) bool {
	switch strings.ToLower(strings.TrimSpace(rel)) {
	case "contains", "part_of", "partof":
		return true
	default:
		return false
	}
}
