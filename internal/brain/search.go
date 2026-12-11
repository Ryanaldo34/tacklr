package brain

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// SearchRequest is one search: free text, an optional kind, and filters on
// the records' fields. Without a query, a kind or filters list the matching
// records. Within limits the search to the parts of one record, and Near to
// the records a graph walk reaches.
type SearchRequest struct {
	Query   string
	Kind    string // optional; with registered kinds, one of them
	Filters Filter
	// Within is a record, or a part (meaning its record); the results are
	// that record's parts that match the query.
	Within uuid.UUID
	Near   *Near
	Limit  int
}

// Near limits a search to the records within Depth graph hops of ID over
// Relations: the ones a related call on ID would walk to.
type Near struct {
	ID        uuid.UUID
	Relations []string // graph relations; empty follows every relation
	Direction string   // DirectionOut, DirectionIn or DirectionBoth (the default)
	Depth     int      // default 1, capped by MaxExpandHops
	Edges     EdgeFilter
}

// Search ranks records for a query in one list: the store's records and
// parts, the messages of the session Scope.SessionID names, and, with a
// graph, its objects and the links whose notes match. Each backend ranks
// its own data; Search fuses the lists by reciprocal rank, so a record found
// by several sources ranks higher, and reads every result from the store.
//
// A query that is a UUID returns that object. A query in double quotes is
// matched literally: only the store's exact searches run. Links rank only in
// a search without a kind or filters, since filters describe records, and
// session messages only in a search without filters other than their kind.
// When the graph fails, Search returns the store's results.
//
// With no query, a kind or filters list the matching records newest first,
// from the store. Within searches only the store, for that record's parts:
// the graph's objects and links are other records, so they do not apply.
// Near asks the graph for the records the walk reaches, at most FrontierK
// of each hop (Page.Truncated when a hop had more), and ranks the store's
// records and the graph's objects among them only; links do not rank.
func (e *Engine) Search(ctx context.Context, scope Scope, req SearchRequest) (knowledge.Page, Rest, error) {
	if err := checkScope(ctx, scope.Namespace); err != nil {
		return knowledge.Page{}, Rest{}, err
	}
	f := req.Filters
	if req.Kind != "" {
		f.Kind = StringMatch{Eq: req.Kind}
	}
	query := strings.TrimSpace(req.Query)
	switch {
	case query == "" && req.Within != uuid.Nil:
		return knowledge.Page{}, Rest{}, fmt.Errorf("%w: within needs a query; related lists a record's parts", ErrInvalid)
	case query == "" && f.empty():
		return knowledge.Page{}, Rest{}, fmt.Errorf("%w: give a query, or a kind or filters to list records", ErrInvalid)
	case req.Near != nil && query == "":
		return knowledge.Page{}, Rest{}, fmt.Errorf("%w: near needs a query; related lists a record's neighborhood", ErrInvalid)
	case req.Near != nil && req.Within != uuid.Nil:
		return knowledge.Page{}, Rest{}, fmt.Errorf("%w: give within or near, not both", ErrInvalid)
	}
	filters, err := f.Plan(e.kinds)
	if err != nil {
		return knowledge.Page{}, Rest{}, err
	}
	if len(e.kinds) > 0 && !f.Kind.set() {
		filters = append(filters, inCondition(FieldKind, slices.Sorted(maps.Keys(e.kinds))))
	}
	limit := e.normalizeLimit(req.Limit)
	host := scope
	host.SessionID = ""
	if query == "" {
		return e.list(ctx, scope, host, filters, limit)
	}
	if id, err := uuid.Parse(query); err == nil && id != uuid.Nil {
		return e.page(ctx, scope, Rest{refs: []ref{{ID: id}}}, limit)
	}
	text, exact := strings.CutPrefix(query, `"`)
	if exact {
		text = strings.TrimSuffix(text, `"`)
	}
	text = strings.TrimSpace(text)
	if req.Within != uuid.Nil {
		return e.searchWithin(ctx, scope, host, req.Within, text, exact, filters, limit)
	}
	var near Reached
	if req.Near != nil {
		if near, err = e.reach(ctx, scope, *req.Near); err != nil || len(near.IDs) == 0 {
			return knowledge.Page{Results: knowledge.Results{}, Truncated: near.Truncated}, Rest{}, err
		}
	}
	sources, err := e.searchSources(ctx, scope, host, text, exact, f, req.Near == nil, filters, near.IDs)
	if err != nil {
		return knowledge.Page{}, Rest{}, err
	}
	refs := rrf(defaultRRFk, sources, ref.key, func(r *ref) *float64 { return &r.Score },
		func(a, b ref) int { return strings.Compare(a.key(), b.key()) })
	rest := Rest{refs: refs[:min(len(refs), e.cfg.MaxResultSetSize)], filter: filters, truncated: near.Truncated}
	return e.page(ctx, scope, rest, limit)
}

// reach is the records near asks for. It walks the graph only, so it
// needs a graph, and a containment relation is not one.
func (e *Engine) reach(ctx context.Context, scope Scope, near Near) (Reached, error) {
	if e.graph == nil {
		return Reached{}, fmt.Errorf("%w: near needs a graph", ErrUnsupported)
	}
	w, children, err := e.walkFrom(near.ID, near.Relations, near.Direction, near.Depth, near.Edges)
	switch {
	case err != nil:
		return Reached{}, err
	case children && len(near.Relations) > 0:
		return Reached{}, fmt.Errorf("%w: near follows graph relations; within searches a record's parts", ErrInvalid)
	}
	reached, err := e.graph.Reach(ctx, scope, e.walk(w))
	if err != nil {
		return Reached{}, fmt.Errorf("brain: graph walk: %w", err)
	}
	return reached, nil
}

// list pages the records filters match under host, newest first.
func (e *Engine) list(ctx context.Context, scope, host Scope, filters FilterPlan, limit int) (knowledge.Page, Rest, error) {
	hits, err := e.store.Search(ctx, host, RecordSearch{Filters: filters, Limit: e.cfg.MaxResultSetSize, Now: time.Now().UTC()})
	if err != nil {
		return knowledge.Page{}, Rest{}, fmt.Errorf("brain: list records: %w", err)
	}
	refs := make([]ref, len(hits))
	for i, h := range hits {
		refs[i] = ref{ID: h.ID}
	}
	return e.page(ctx, scope, Rest{refs: refs}, limit)
}

// searchWithin ranks the parts of within's record (a part names its record)
// for text; each result is a part with the snippet that matched.
func (e *Engine) searchWithin(ctx context.Context, scope, host Scope, within uuid.UUID, text string, exact bool, filters FilterPlan, limit int) (knowledge.Page, Rest, error) {
	obj, err := e.store.Get(ctx, host, within)
	var hits []ScoredID
	if err == nil {
		hits, err = e.store.Search(ctx, host, RecordSearch{Query: text, Filters: filters, Exact: exact, Within: *cmp.Or(obj.ParentID, &obj.ID), Limit: e.cfg.MaxResultSetSize, Now: time.Now().UTC()})
	}
	if err != nil {
		return knowledge.Page{}, Rest{}, fmt.Errorf("brain: within %s: %w", within, err)
	}
	return e.page(ctx, scope, Rest{refs: e.partRefs(hits, text)}, limit)
}

// partRefs are the part hits among hits, each its own result with the
// snippet that matched.
func (e *Engine) partRefs(hits []ScoredID, text string) []ref {
	var refs []ref
	for _, h := range hits {
		if h.ParentID != nil {
			refs = append(refs, ref{ID: h.ID, Score: h.Score, Evidence: []knowledge.Evidence{{
				PartID: h.ID, Title: h.Title, Snippet: snippetAround(h.Content, text, e.cfg.SnippetCap), Score: h.Score, Position: h.Position,
			}}})
		}
	}
	return refs
}

// searchSources runs at once the store's search under host, the session's
// when scope names one and f allows its messages, and, with a graph, its
// object and, withLinks, link searches, and returns their ranked lists;
// ids, when set, are the only records they rank. Links rank only when the
// caller narrowed nothing: filters describe records, and near describes
// where they are. A graph error is logged and its lists left empty.
func (e *Engine) searchSources(ctx context.Context, scope, host Scope, text string, exact bool, f Filter, withLinks bool, filters FilterPlan, ids []uuid.UUID) ([][]ref, error) {
	now := time.Now().UTC()
	sources := make([][]ref, 4)
	errs := make([]error, 4)
	var wg sync.WaitGroup
	wg.Go(func() {
		hits, err := e.store.Search(ctx, host, RecordSearch{Query: text, Filters: filters, Exact: exact, IDs: ids, Limit: e.cfg.CandidateK, Now: now})
		if err != nil {
			errs[0] = fmt.Errorf("brain: store search: %w", err)
			return
		}
		for _, p := range promoteParents(hits, e.cfg.EvidenceN, text, e.cfg.SnippetCap) {
			sources[0] = append(sources[0], ref{ID: p.ParentID, Evidence: p.Evidence})
		}
	})
	if sid := scope.SessionID; sid != "" && ids == nil && f.allowsSessionMessages() {
		wg.Go(func() {
			session := Scope{Namespace: scope.Namespace.ForSession(sid), Principals: scope.Principals, SessionID: sid}
			hits, err := e.store.Search(ctx, session, RecordSearch{Query: text, Exact: exact, Limit: e.cfg.CandidateK, Now: now})
			if err != nil {
				errs[1] = fmt.Errorf("brain: session search: %w", err)
				return
			}
			sources[1] = e.partRefs(hits, text)
		})
	}
	if e.graph != nil && !exact {
		wg.Go(func() {
			hits, err := e.graph.FindObjects(ctx, scope, ObjectSearch{Query: text, Filters: filters, IDs: ids, Limit: e.cfg.CandidateK, Now: now})
			if err != nil {
				errs[2] = fmt.Errorf("brain: graph object search: %w", err)
				return
			}
			for _, h := range hits {
				sources[2] = append(sources[2], ref{ID: h.ID, Check: true})
			}
		})
		if withLinks {
			wg.Go(func() {
				hits, err := e.graph.FindLinks(ctx, scope, LinkSearch{Query: text, Limit: e.cfg.CandidateK, Now: now})
				if err != nil {
					errs[3] = fmt.Errorf("brain: graph link search: %w", err)
					return
				}
				for _, h := range hits {
					sources[3] = append(sources[3], ref{Link: &linkRef{From: h.FromID, To: h.ToID, Relation: h.RelationType, Meta: h.Meta}})
				}
			})
		}
	}
	wg.Wait()
	if err := errors.Join(errs[:2]...); err != nil {
		return nil, err
	}
	if graphErr := errors.Join(errs[2:]...); graphErr != nil {
		slog.WarnContext(ctx, "graph search failed; returning the store's results", "error", graphErr)
	}
	return sources, nil
}

// uniqueUUIDs drops repeated ids, keeping the first order.
func uniqueUUIDs(ids []uuid.UUID) []uuid.UUID {
	seen := make(map[uuid.UUID]struct{}, len(ids))
	out := make([]uuid.UUID, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}
