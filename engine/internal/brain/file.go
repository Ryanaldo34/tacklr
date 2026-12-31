package brain

import (
	"context"
	"crypto/sha256"
	"maps"
	"path"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// PutFile puts f's record, at f.Path made absolute and clean, with its
// parts (PutTree), in scope's namespace narrowed by f.Namespace
// (Namespace.Bind). The record's id comes from its namespace and its
// path, so putting a file at the same path in the same namespace again
// replaces its record and parts. It fails with ErrInvalid for a namespace
// that would change scope's, and as PutTree does.
func (e *Engine) PutFile(ctx context.Context, scope Scope, f knowledge.File) (Object, error) {
	ns, err := scope.namespace.Bind(f.Namespace)
	if err != nil {
		return Object{}, err
	}
	p := path.Join("/", f.Path)
	props := map[string]any{}
	maps.Copy(props, f.Properties)
	props[PropVFSPath] = p
	parent := Object{
		ID: uuid.NewHash(sha256.New(), uuid.NameSpaceURL, []byte(ns.Key()+p), 8), Kind: f.Kind, Title: f.Title, Summary: f.Summary,
		Properties: props, Namespace: ns, Readers: f.Readers,
	}
	parts := make([]Object, len(f.Parts))
	for i, part := range f.Parts {
		parts[i] = Object{Kind: part.Kind, Title: part.Title, Content: part.Content}
	}
	return e.PutTree(ctx, scope, parent, Parts(parts...))
}
