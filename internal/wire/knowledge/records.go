package knowledge

import (
	"iter"
	"time"

	"github.com/google/uuid"
)

// Result is one ranked result of Search or Related: an object, or a link
// whose note matched a search.
type Result struct {
	Object *RichObject `json:"object,omitempty"`
	Link   *LinkResult `json:"link,omitempty"`
}

// Results are a page's results, best first.
type Results []Result

// Objects yields the objects among rs, in order.
func (rs Results) Objects() iter.Seq[RichObject] {
	return func(yield func(RichObject) bool) {
		for _, r := range rs {
			if r.Object != nil && !yield(*r.Object) {
				return
			}
		}
	}
}

// Links yields the links among rs, in order.
func (rs Results) Links() iter.Seq[LinkResult] {
	return func(yield func(LinkResult) bool) {
		for _, r := range rs {
			if r.Link != nil && !yield(*r.Link) {
				return
			}
		}
	}
}

// LinkResult is a relationship whose note matched, with both of its ends.
type LinkResult struct {
	From     RichObject `json:"from"`
	To       RichObject `json:"to"`
	Relation string     `json:"relation"`
	Meta     EdgeMeta   `json:"meta"`
	Score    float64    `json:"score"`
}

// Page is one page of search or related results, best first. More reports
// that further results follow, which a request with More pages on to.
type Page struct {
	Results Results `json:"results"`
	Facets  Facets  `json:"facets"`
	More    bool    `json:"more"`
	// Counts is everything a Related call reaches, when it asked to count.
	Counts *Counts `json:"counts,omitempty"`
	// Truncated reports a graph walk with a hop past its frontier: its
	// later hops, or the records a near search ranked, left some out.
	Truncated bool `json:"truncated,omitempty"`
}

// Facets count the kinds and the common property values of a page's
// objects, so a caller can narrow a search with values that exist. With
// registered kinds they cover each kind's fields; in open mode, the
// properties with few distinct values on the page.
type Facets struct {
	Kinds      map[string]int            `json:"kinds,omitempty"`
	Properties map[string]map[string]int `json:"properties,omitempty"`
}

// Counts are the objects a walk reaches. Total counts each object once;
// ByRelation counts each object under every relation that reached it at
// its depth, so the values can sum to more than Total.
type Counts struct {
	Total      int            `json:"total"`
	ByRelation map[string]int `json:"by_relation,omitempty"`
}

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

// Evidence is a part that justified a parent hit during search.
type Evidence struct {
	PartID   uuid.UUID `json:"part_id"`
	Title    string    `json:"title,omitempty"`
	Snippet  string    `json:"snippet,omitempty"`
	Score    float64   `json:"score,omitempty"`
	Position *int      `json:"position,omitempty"`
}

// RichObject is the agent-facing object reference (never a bare id).
type RichObject struct {
	ID          uuid.UUID      `json:"id"`
	Kind        string         `json:"kind"`
	Title       string         `json:"title,omitempty"`
	Summary     string         `json:"summary,omitempty"`
	Score       *float64       `json:"score,omitempty"`
	Properties  map[string]any `json:"properties,omitempty"`
	Content     string         `json:"content,omitempty"` // set by read; omitted on search hits
	ContentType string         `json:"content_type,omitempty"`
	ParentID    *uuid.UUID     `json:"parent_id,omitempty"`
	Position    *int           `json:"position,omitempty"`
	Evidence    []Evidence     `json:"evidence,omitempty"`
	// Relation is set on expand graph neighbors (how this object was reached).
	Relation  *Relation `json:"relation,omitempty"`
	CreatedAt time.Time `json:"created_at,omitempty"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

// Relation is how a related object was reached: a child or parent, or an
// edge. An edge hop says the object it was followed from (Via), so the hops
// of one Related call with depth trace a path back to the start. EdgeMeta
// fields are embedded so agent JSON stays flat (note, status, role, …).
type Relation struct {
	Type      string     `json:"type"`
	Direction string     `json:"direction,omitempty"` // out | in, from Via
	Depth     int        `json:"depth,omitempty"`     // hops from the start
	Via       *uuid.UUID `json:"via,omitempty"`       // the object the edge was followed from
	EdgeMeta
}

// Opened is an object read in full: its content, its kind's fields (which
// ones a search can filter on), and its first children.
type Opened struct {
	Object RichObject `json:"object"`
	Kind   *KindSpec  `json:"kind,omitempty"`
	// Children are its first parts; MoreChildren reports more (related
	// lists them all).
	Children     []RichObject `json:"children,omitempty"`
	MoreChildren bool         `json:"more_children,omitempty"`
}

// File is the record of a workspace file: its path, which a tool argument
// that takes a record names it by, its kind, title, summary
// and properties, the namespace that narrows the scope's it is kept in, the
// principals who read it (none: every scope that covers it), and its text
// as parts, in order.
type File struct {
	Path       string         `json:"path"`
	Kind       string         `json:"kind"`
	Title      string         `json:"title,omitempty"`
	Summary    string         `json:"summary,omitempty"`
	Properties map[string]any `json:"properties,omitempty"`
	Namespace  Namespace      `json:"namespace,omitempty"`
	Readers    []string       `json:"readers,omitempty"`
	Parts      []FilePart     `json:"parts,omitempty"`
}

// FilePart is one part of a file's text: its kind (a part kind of the
// catalog), its title and its content.
type FilePart struct {
	Kind    string `json:"kind"`
	Title   string `json:"title,omitempty"`
	Content string `json:"content"`
}
