package brain

import (
	"context"
	"fmt"
	"path"
	"strings"

	"github.com/google/uuid"
)

// Opened is an object read in full: its content, its kind's fields (which
// ones a search can filter on), and its first children.
type Opened struct {
	Object RichObject `json:"object"`
	Kind   *KindSpec  `json:"kind,omitempty"`
	// Children are the first openChildren parts; MoreChildren reports more
	// (Related lists them all).
	Children     []RichObject `json:"children,omitempty"`
	MoreChildren bool         `json:"more_children,omitempty"`
}

// openChildren is how many children Open lists.
const openChildren = 10

// Resolve returns the id ref names under scope: ref is a UUID, or the
// virtual path of an indexed file (its PropVFSPath property).
func (e *Engine) Resolve(ctx context.Context, scope Scope, ref string) (uuid.UUID, error) {
	if err := checkScope(ctx, scope.Namespace); err != nil {
		return uuid.Nil, err
	}
	ref = strings.TrimSpace(ref)
	if id, err := uuid.Parse(ref); err == nil {
		return id, nil
	}
	if !path.IsAbs(ref) {
		return uuid.Nil, fmt.Errorf("%w: %q is neither a UUID nor a path", ErrInvalid, ref)
	}
	obj, err := e.store.GetByPath(ctx, scope, path.Clean(ref))
	if err != nil {
		return uuid.Nil, err
	}
	return obj.ID, nil
}

// Open reads the object id names in full under scope, with its first
// children, in one store read, with its kind when the kind is registered.
func (e *Engine) Open(ctx context.Context, scope Scope, id uuid.UUID) (Opened, error) {
	if err := checkScope(ctx, scope.Namespace); err != nil {
		return Opened{}, err
	}
	if id == uuid.Nil {
		return Opened{}, fmt.Errorf("%w: object id is required", ErrInvalid)
	}
	tree, err := e.store.GetTree(ctx, scope, id, PartQuery{Limit: openChildren + 1})
	if err != nil {
		return Opened{}, err
	}
	out := Opened{Object: tree.Object.Rich(true)}
	if spec, ok := e.kinds[tree.Object.Kind]; ok {
		out.Kind = &spec
	}
	if !tree.Object.IsPart() {
		out.MoreChildren = len(tree.Parts) > openChildren
		for _, k := range tree.Parts[:min(len(tree.Parts), openChildren)] {
			out.Children = append(out.Children, k.Rich(false))
		}
	}
	ids := []uuid.UUID{id}
	for _, c := range out.Children {
		ids = append(ids, c.ID)
	}
	if err := e.recordRead(ctx, scope, ids); err != nil {
		return Opened{}, err
	}
	return out, nil
}

// Get returns the stored object id names under scope, as the store holds it
// (with Readers and properties), for hosts. The agent tools use Open.
func (e *Engine) Get(ctx context.Context, scope Scope, id uuid.UUID) (Object, error) {
	if err := checkScope(ctx, scope.Namespace); err != nil {
		return Object{}, err
	}
	if id == uuid.Nil {
		return Object{}, fmt.Errorf("%w: object id is required", ErrInvalid)
	}
	obj, err := e.store.Get(ctx, scope, id)
	if err != nil {
		return Object{}, err
	}
	return obj, e.recordRead(ctx, scope, []uuid.UUID{id})
}
