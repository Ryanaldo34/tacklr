package harness

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
)

// knowledge is the scope of a knowledge hook that narrows the scope of the
// call's turn, its ceiling, with namespace: namespace adds attributes, and
// cannot change the ceiling's. It fails with the brain's error for a
// namespace that would change the ceiling, and for a turn with no scope.
func (l *callStream) knowledge(namespace knowledge.Namespace) (brain.Scope, error) {
	bound, err := l.scope.Namespace.Bind(namespace)
	if err != nil {
		return brain.Scope{}, err
	}
	return brain.Scope{Namespace: bound, Principals: l.scope.Principals, SessionID: l.info.ID}, nil
}

// ref is the id of the object ref names in scope, by UUID or a file's vfs
// path; its error names the request's field.
func (h *hosted) ref(ctx context.Context, scope brain.Scope, ref, field string) (uuid.UUID, error) {
	id, err := h.brain.Resolve(ctx, scope, ref)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%s: %w", field, err)
	}
	return id, nil
}

// page is the next page of the call's previous op with more, else the page
// of call, and keeps the page's rest for the call's next more, as a write
// of cc's call, by the call's tool and op. A job's page keeps no rest, so
// a job has no next page.
func (l *callStream) page(ctx context.Context, cc *callContext, op string, scope brain.Scope, more bool, limit int, call func() (knowledge.Page, brain.Rest, error)) (agenthost.Page, error) {
	key := l.tool + "/" + op
	var page knowledge.Page
	var rest brain.Rest
	var err error
	if more {
		var prev brain.Rest
		if cc != nil {
			prev = cc.rest(key)
		}
		if prev.Empty() {
			return agenthost.Page{}, fmt.Errorf("no more results; call %s again without more", l.tool)
		}
		page, rest, err = l.brain.Next(ctx, scope, prev, limit)
	} else {
		page, rest, err = call()
	}
	if err == nil && cc != nil {
		cc.setRest(key, rest)
	}
	return agenthost.Page{Page: page}, err
}

// search is knowledge.search.
func (l *callStream) search(ctx context.Context, cc *callContext, scope brain.Scope, b agenthost.Search) (agenthost.Page, error) {
	filters, err := brain.DecodeFilter(b.Filters)
	if err != nil {
		return agenthost.Page{}, err
	}
	return l.page(ctx, cc, "search", scope, b.More, b.Limit, func() (knowledge.Page, brain.Rest, error) {
		req := brain.SearchRequest{Query: b.Query, Kind: b.Kind, Filters: filters, Limit: b.Limit}
		if strings.TrimSpace(b.Within) != "" {
			if req.Within, err = l.ref(ctx, scope, b.Within, "within"); err != nil {
				return knowledge.Page{}, brain.Rest{}, err
			}
		}
		if near := b.Near; near != nil {
			id, err := l.ref(ctx, scope, near.Ref, "near.ref")
			if err != nil {
				return knowledge.Page{}, brain.Rest{}, err
			}
			req.Near = &brain.Near{ID: id, Relations: near.Relations, Depth: near.Depth}
		}
		return l.brain.Search(ctx, scope, req)
	})
}

// open is knowledge.open.
func (l *callStream) open(ctx context.Context, scope brain.Scope, b agenthost.Ref) (agenthost.Opened, error) {
	id, err := l.ref(ctx, scope, b.Ref, "ref")
	if err != nil {
		return agenthost.Opened{}, err
	}
	opened, err := l.brain.Open(ctx, scope, id)
	return agenthost.Opened{Opened: opened}, err
}

// related is knowledge.related.
func (l *callStream) related(ctx context.Context, cc *callContext, scope brain.Scope, b agenthost.Related) (agenthost.Page, error) {
	return l.page(ctx, cc, "related", scope, b.More, b.Limit, func() (knowledge.Page, brain.Rest, error) {
		id, err := l.ref(ctx, scope, b.Ref, "ref")
		if err != nil {
			return knowledge.Page{}, brain.Rest{}, err
		}
		req := brain.RelatedRequest{
			ID: id, Relations: b.Relations, Direction: b.Direction, Depth: b.Depth,
			Edges: brain.EdgeFilter{Status: strings.TrimSpace(b.Status)}, Limit: b.Limit, Count: true,
		}
		if kind := strings.TrimSpace(b.Kind); kind != "" {
			req.Filters.Kind = brain.StringMatch{Eq: kind}
		}
		return l.brain.Related(ctx, scope, req)
	})
}

// save is knowledge.save: only a kind of the agent host's write kinds.
func (l *callStream) save(ctx context.Context, scope brain.Scope, b agenthost.Save) (agenthost.Saved, error) {
	o, kinds := b.Object, l.reg.Manifest.Knowledge.WriteKinds
	if !slices.Contains(kinds, o.Kind) {
		return agenthost.Saved{}, fault.Correctionf(fault.ErrInvalid, "kind %q cannot be saved; kinds: %s", o.Kind, strings.Join(kinds, ", "))
	}
	obj := brain.Object{Kind: o.Kind, Title: o.Title, Summary: o.Summary, Content: o.Content, Properties: o.Properties}
	if o.ID != "" {
		var err error
		if obj.ID, err = uuid.Parse(o.ID); err != nil {
			return agenthost.Saved{}, fault.Correctionf(fault.ErrInvalid, "id must be a UUID: %v", err)
		}
	}
	saved, err := l.brain.Save(ctx, scope, obj)
	return agenthost.Saved{Object: saved.Rich(true)}, err
}

// link is knowledge.link: only with a graph.
func (l *callStream) link(ctx context.Context, scope brain.Scope, b agenthost.Link) (agenthost.Linked, error) {
	if !l.brain.HasGraph() {
		return agenthost.Linked{}, errors.New("the engine's brain has no graph to link in")
	}
	from, err := l.ref(ctx, scope, b.From, "from")
	if err != nil {
		return agenthost.Linked{}, err
	}
	to, err := l.ref(ctx, scope, b.To, "to")
	if err != nil {
		return agenthost.Linked{}, err
	}
	req := brain.LinkRequest{From: from, To: to, Relation: b.Relation, Meta: knowledge.EdgeMeta{Note: b.Note, Role: b.Role}, Remove: b.Remove}
	return agenthost.Linked{From: from.String(), To: to.String()}, l.brain.Link(ctx, scope, req)
}

// run is sandbox.run: the script runs on the session's warm worker with
// the turn's mounts, those of run rc.
func (l *callStream) run(ctx context.Context, rc *runContext, b agenthost.Script) (agenthost.Ran, error) {
	out, err := l.sandbox.Run(ctx, b.Script, rc.Bindings())
	return agenthost.Ran(out), err
}
