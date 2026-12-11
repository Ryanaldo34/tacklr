package brain

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// maxFacetValues is the most distinct values an open-mode property may have
// on one page and still be a facet: more is an identifier, not a facet.
const maxFacetValues = 5

// Rest is the remainder of a Search or Related call: ranked ids, scores
// and evidence, not rows, and for Related the cursors of a record's
// children and of its graph walk, so it stays small. Next reads its next
// page from the store, continuing the children, then the walk, when the
// ids run out. It marshals to JSON, so a caller can keep it
// across processes (the agent tools keep it in the session checkpoint).
type Rest struct {
	refs      []ref
	filter    FilterPlan
	parts     *partRest
	walk      *walkRest
	truncated bool
}

// ref is one ranked, not yet read result.
type ref struct {
	ID       uuid.UUID            `json:"id,omitempty"`
	Score    float64              `json:"score,omitempty"`
	Evidence []knowledge.Evidence `json:"evidence,omitempty"`
	Relation *knowledge.Relation  `json:"relation,omitempty"`
	// Check marks a graph hit, whose stored row must pass Rest.filter.
	Check bool     `json:"check,omitempty"`
	Link  *linkRef `json:"link,omitempty"`
}

// linkRef is a link result before its ends are read.
type linkRef struct {
	From     uuid.UUID          `json:"from"`
	To       uuid.UUID          `json:"to"`
	Relation string             `json:"relation"`
	Meta     knowledge.EdgeMeta `json:"meta"`
}

// key identifies a result across sources: its object, or its edge.
func (r ref) key() string {
	if r.Link != nil {
		return r.Link.From.String() + ">" + r.Link.Relation + ">" + r.Link.To.String()
	}
	return r.ID.String()
}

type restJSON struct {
	Refs      []ref      `json:"refs,omitempty"`
	Filter    FilterPlan `json:"filter,omitempty"`
	Parts     *partRest  `json:"parts,omitempty"`
	Walk      *walkRest  `json:"walk,omitempty"`
	Truncated bool       `json:"truncated,omitempty"`
}

// Empty reports whether r holds no results.
func (r Rest) Empty() bool { return len(r.refs) == 0 && r.parts == nil && r.walk == nil }

// MarshalJSON implements json.Marshaler.
func (r Rest) MarshalJSON() ([]byte, error) {
	return json.Marshal(restJSON{Refs: r.refs, Filter: r.filter, Parts: r.parts, Walk: r.walk, Truncated: r.truncated})
}

// UnmarshalJSON implements json.Unmarshaler.
func (r *Rest) UnmarshalJSON(b []byte) error {
	var v restJSON
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	r.refs, r.filter, r.parts, r.walk, r.truncated = v.Refs, v.Filter, v.Parts, v.Walk, v.Truncated
	return nil
}

// Next returns the next page of rest, at most limit results.
func (e *Engine) Next(ctx context.Context, scope Scope, rest Rest, limit int) (knowledge.Page, Rest, error) {
	if err := checkScope(ctx, scope.Namespace); err != nil {
		return knowledge.Page{}, Rest{}, err
	}
	return e.page(ctx, scope, rest, e.normalizeLimit(limit))
}

// page reads results from the front of rest until it has limit of them or
// rest runs out. When its ids run out it reads the store's next page of
// children, then asks the graph for the walk's next page. A result whose
// row the scope cannot read, or a graph hit whose stored row fails the
// filter, is skipped.
func (e *Engine) page(ctx context.Context, scope Scope, rest Rest, limit int) (knowledge.Page, Rest, error) {
	var results knowledge.Results
	refs, parts, walk, truncated := rest.refs, rest.parts, rest.walk, rest.truncated
	for len(results) < limit && (len(refs) > 0 || parts != nil || walk != nil) {
		if len(refs) == 0 && parts != nil {
			n := limit - len(results)
			t, err := e.store.GetTree(ctx, scope, parts.ID, PartQuery{Filters: rest.filter, After: &parts.After, Limit: n + 1})
			if err != nil {
				return knowledge.Page{}, Rest{}, fmt.Errorf("brain: children of %s: %w", parts.ID, err)
			}
			refs, parts = childRefs(parts.ID, t.Parts, n)
			continue
		}
		if len(refs) == 0 {
			if e.graph == nil {
				return knowledge.Page{}, Rest{}, fmt.Errorf("%w: continuing a graph walk needs a graph", ErrUnsupported)
			}
			next, err := e.graph.Neighborhood(ctx, scope, e.walkQuery(walk, rest.filter, limit-len(results), false))
			if err != nil {
				return knowledge.Page{}, Rest{}, fmt.Errorf("brain: graph walk: %w", err)
			}
			refs, walk, truncated = neighborRefs(next.Neighbors), walk.after(next), truncated || next.Truncated
			continue
		}
		batch := refs[:min(limit-len(results), len(refs))]
		refs = refs[len(batch):]
		got, err := e.read(ctx, scope, batch, rest.filter)
		if err != nil {
			return knowledge.Page{}, Rest{}, err
		}
		results = append(results, got...)
	}
	var ids []uuid.UUID
	for o := range results.Objects() {
		ids = append(ids, o.ID)
	}
	for l := range results.Links() {
		ids = append(ids, l.From.ID, l.To.ID)
	}
	if err := e.recordRead(ctx, scope, uniqueUUIDs(ids)); err != nil {
		return knowledge.Page{}, Rest{}, err
	}
	if results == nil {
		results = knowledge.Results{}
	}
	return knowledge.Page{
		Results:   results,
		Facets:    e.facets(results),
		More:      len(refs) > 0 || parts != nil || walk != nil,
		Truncated: truncated,
	}, Rest{refs: refs, filter: rest.filter, parts: parts, walk: walk, truncated: truncated}, nil
}

// read reads the rows of refs in one GetMany and builds their results in
// order.
func (e *Engine) read(ctx context.Context, scope Scope, refs []ref, plan FilterPlan) (knowledge.Results, error) {
	ids := make([]uuid.UUID, 0, len(refs)*2)
	for _, r := range refs {
		if r.Link != nil {
			ids = append(ids, r.Link.From, r.Link.To)
		} else {
			ids = append(ids, r.ID)
		}
	}
	objs, err := e.store.GetMany(ctx, scope, uniqueUUIDs(ids))
	if err != nil {
		return nil, fmt.Errorf("brain: read results: %w", err)
	}
	byID := make(map[uuid.UUID]Object, len(objs))
	for _, o := range objs {
		byID[o.ID] = o
	}
	out := make(knowledge.Results, 0, len(refs))
	for _, r := range refs {
		if r.Link != nil {
			from, okF := byID[r.Link.From]
			to, okT := byID[r.Link.To]
			if okF && okT {
				out = append(out, knowledge.Result{Link: &knowledge.LinkResult{
					From: from.Rich(false), To: to.Rich(false),
					Relation: r.Link.Relation, Meta: r.Link.Meta, Score: r.Score,
				}})
			}
			continue
		}
		obj, ok := byID[r.ID]
		if !ok || (r.Check && !plan.Match(obj)) {
			continue
		}
		rich := obj.Rich(false)
		if r.Score != 0 {
			rich.Score = new(r.Score)
		}
		rich.Evidence, rich.Relation = r.Evidence, r.Relation
		out = append(out, knowledge.Result{Object: &rich})
	}
	return out, nil
}

// facets counts the kinds and the common property values of the objects
// among results.
func (e *Engine) facets(results knowledge.Results) knowledge.Facets {
	f := knowledge.Facets{Kinds: map[string]int{}, Properties: map[string]map[string]int{}}
	for o := range results.Objects() {
		f.Kinds[o.Kind]++
		spec, registered := e.kinds[o.Kind]
		for k, v := range o.Properties {
			if registered {
				if _, ok := spec.Field(k); !ok {
					continue
				}
			} else if _, ok := FilterValueKey(v); !ok {
				continue
			}
			val := fmt.Sprint(v)
			if f.Properties[k] == nil {
				f.Properties[k] = map[string]int{}
			}
			f.Properties[k][val]++
		}
	}
	if len(e.kinds) == 0 {
		maps.DeleteFunc(f.Properties, func(_ string, vals map[string]int) bool { return len(vals) > maxFacetValues })
	}
	if len(f.Kinds) == 0 {
		f.Kinds = nil
	}
	if len(f.Properties) == 0 {
		f.Properties = nil
	}
	return f
}
