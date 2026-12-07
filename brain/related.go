package brain

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/google/uuid"
)

// RelatedRequest asks for the objects related to one object.
type RelatedRequest struct {
	ID uuid.UUID
	// Relations narrows the result: empty returns the children and every
	// graph relation, "contains" names the children, and any other name a
	// graph relation.
	Relations []string
	// Direction, Depth and Edges shape the graph walk: the direction of the
	// edges from ID (DirectionBoth by default), the hops (default 1, capped
	// by MaxExpandHops), and the edges it follows.
	Direction string
	Depth     int
	Edges     EdgeFilter
	// Filters keep the records returned, with the same fields as a search,
	// before the limit. The walk still goes through records that fail them.
	Filters Filter
	Limit   int
	// Count asks for Page.Counts: everything related that passes Filters.
	Count bool
}

// Related returns the objects related to req.ID in one list, each tagged
// with how it is related: a record's children ("child"), or a part's parent
// ("parent") and nearby parts ("sibling"), then, with a graph, the objects
// its relations reach (the relation, direction, depth and note), in the
// graph's order. Next pages through all of them: the graph walk continues
// from a cursor, so no neighbor is out of reach. Without a graph Related
// returns the children only. When the graph fails, Related returns the
// children, unless only graph relations were asked for.
func (e *Engine) Related(ctx context.Context, scope Scope, req RelatedRequest) (Page, Rest, error) {
	if err := checkScope(ctx, scope.Namespace); err != nil {
		return Page{}, Rest{}, err
	}
	walk, children, err := e.walkFrom(req.ID, req.Relations, req.Direction, req.Depth, req.Edges)
	if err != nil {
		return Page{}, Rest{}, err
	}
	plan, err := req.Filters.Plan(e.kinds)
	if err != nil {
		return Page{}, Rest{}, err
	}
	limit := e.normalizeLimit(req.Limit)
	rest := Rest{filter: plan}
	var counts *Counts
	if children {
		if rest.refs, rest.parts, counts, err = e.containment(ctx, scope, req.ID, plan, limit); err != nil {
			return Page{}, Rest{}, err
		}
	} else if _, err := e.store.Get(ctx, scope, req.ID); err != nil {
		return Page{}, Rest{}, err
	}
	if e.graph != nil && (len(req.Relations) == 0 || len(walk.Relations) > 0) {
		rest.walk = walk
		if req.Count || rest.parts == nil {
			first, err := e.graph.Neighborhood(ctx, scope, e.walkQuery(walk, plan, limit, req.Count))
			switch {
			case err == nil:
				counts = counts.add(first.Counts)
				if rest.parts == nil {
					rest.refs = append(rest.refs, neighborRefs(first.Neighbors)...)
					rest.walk, rest.truncated = walk.after(first), first.Truncated
				}
			case children:
				slog.WarnContext(ctx, "graph walk failed; returning children only", "error", err)
				rest.walk = nil
			default:
				return Page{}, Rest{}, fmt.Errorf("brain: graph walk: %w", err)
			}
		}
	}
	page, rest, err := e.page(ctx, scope, rest, limit)
	if err != nil {
		return Page{}, Rest{}, err
	}
	if req.Count {
		page.Counts = counts
	}
	return page, rest, nil
}

// walkFrom checks and normalizes a walk from id: the graph relations among
// rels (trimmed and unique), the direction (DirectionBoth when empty), and
// the depth (at least 1, at most MaxExpandHops). children reports that rels
// are empty or name containment.
func (e *Engine) walkFrom(id uuid.UUID, rels []string, dir string, depth int, edges EdgeFilter) (w *walkRest, children bool, err error) {
	if id == uuid.Nil {
		return nil, false, fmt.Errorf("%w: object id is required", ErrInvalid)
	}
	w = &walkRest{ID: id, Direction: cmp.Or(strings.TrimSpace(dir), DirectionBoth), Depth: min(max(depth, 1), e.cfg.MaxExpandHops), Edges: edges}
	if !slices.Contains([]string{DirectionOut, DirectionIn, DirectionBoth}, w.Direction) {
		return nil, false, fmt.Errorf("%w: direction %q: want %s, %s or %s", ErrInvalid, dir, DirectionOut, DirectionIn, DirectionBoth)
	}
	children = len(rels) == 0
	for _, rel := range rels {
		rel = strings.TrimSpace(rel)
		switch {
		case rel == "":
			return nil, false, fmt.Errorf("%w: a relation is empty", ErrInvalid)
		case isContainment(rel):
			children = true
		case !slices.Contains(w.Relations, rel):
			w.Relations = append(w.Relations, rel)
		}
	}
	return w, children, nil
}

// containment reads id's containment that passes plan in one store read: a
// record's first children, with the cursor to the rest when there are
// more, or a part's parent and the parts within SiblingRadius positions of
// it; and counts all of it.
func (e *Engine) containment(ctx context.Context, scope Scope, id uuid.UUID, plan FilterPlan, limit int) ([]ref, *partRest, *Counts, error) {
	n := max(limit, 2*e.cfg.SiblingRadius+1)
	t, err := e.store.GetTree(ctx, scope, id, PartQuery{Filters: plan, Around: e.cfg.SiblingRadius, Limit: n + 1})
	if err != nil {
		return nil, nil, nil, err
	}
	if !t.Object.IsPart() {
		refs, parts := childRefs(id, t.Parts, n)
		return refs, parts, &Counts{Total: t.Total, ByRelation: map[string]int{RelationChild: t.Total}}, nil
	}
	var refs []ref
	c := &Counts{ByRelation: map[string]int{}}
	add := func(o Object, rel string) {
		refs = append(refs, ref{ID: o.ID, Relation: &Relation{Type: rel}})
		c.Total++
		c.ByRelation[rel]++
	}
	if t.Parent != nil && plan.Match(*t.Parent) {
		add(*t.Parent, RelationParent)
	}
	for _, sib := range t.Parts {
		if sib.ID != id {
			add(sib, RelationSibling)
		}
	}
	return refs, nil, c, nil
}

// childRefs are the refs of the first n of parts, a page of record's
// children, and the cursor after them when parts holds more.
func childRefs(record uuid.UUID, parts []Object, n int) ([]ref, *partRest) {
	page := parts[:min(n, len(parts))]
	refs := make([]ref, len(page))
	for i, p := range page {
		refs[i] = ref{ID: p.ID, Relation: &Relation{Type: RelationChild}}
	}
	if len(parts) <= n {
		return refs, nil
	}
	return refs, &partRest{ID: record, After: page[n-1].key()}
}

// partRest is the rest of a record's children that Next continues: the
// record and the key of the last child read.
type partRest struct {
	ID    uuid.UUID `json:"id"`
	After PartKey   `json:"after"`
}

// add is c with more's counts added; either may be nil.
func (c *Counts) add(more *Counts) *Counts {
	if c == nil || more == nil {
		return cmp.Or(c, more)
	}
	out := &Counts{Total: c.Total + more.Total, ByRelation: maps.Clone(c.ByRelation)}
	for rel, n := range more.ByRelation {
		out.ByRelation[rel] += n
	}
	return out
}

// walkRest is a graph walk that Next continues: the walk and the cursor
// after its last page.
type walkRest struct {
	ID        uuid.UUID  `json:"id"`
	Relations []string   `json:"relations,omitempty"`
	Direction string     `json:"direction"`
	Depth     int        `json:"depth"`
	Edges     EdgeFilter `json:"edges,omitzero"`
	After     string     `json:"after"`
}

// after is w continued after page, or nil when the walk is done.
func (w *walkRest) after(page NeighborPage) *walkRest {
	if page.Next == "" || len(page.Neighbors) == 0 {
		return nil
	}
	next := *w
	next.After = page.Next
	return &next
}

// walk is the graph walk w describes.
func (e *Engine) walk(w *walkRest) Walk {
	return Walk{ObjectID: w.ID, Relations: w.Relations, Direction: w.Direction, MaxHops: w.Depth, Edges: w.Edges, FrontierK: e.cfg.FrontierK}
}

// walkQuery is the page of w after w.After.
func (e *Engine) walkQuery(w *walkRest, filters FilterPlan, limit int, count bool) NeighborhoodQuery {
	return NeighborhoodQuery{Walk: e.walk(w), Filters: filters, After: w.After, Limit: limit, Count: count}
}

// neighborRefs are the refs of a walk's page. The stored row of each must
// still pass the filters: the graph's copy can be behind the store.
func neighborRefs(hits []GraphNeighbor) []ref {
	refs := make([]ref, len(hits))
	for i, n := range hits {
		refs[i] = ref{ID: n.ObjectID, Check: true, Relation: &Relation{Type: n.RelationType, Direction: n.Direction, Depth: n.Depth, Via: new(n.SourceID), EdgeMeta: n.Meta}}
	}
	return refs
}

// Relation types of the containment results of Related.
const (
	RelationChild   = "child"
	RelationParent  = "parent"
	RelationSibling = "sibling"
)
