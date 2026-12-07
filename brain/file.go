package brain

import (
	"context"
	"crypto/sha256"
	"maps"
	"path"

	"github.com/google/uuid"
)

// File is the record of a workspace file: its path, which a tool argument
// that takes a record names it by (PropVFSPath), its kind, title, summary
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

// PutFile puts f's record, at f.Path made absolute and clean, with its
// parts (PutTree), in scope's namespace narrowed by f.Namespace
// (Namespace.Bind). The record's id comes from its namespace and its
// path, so putting a file at the same path in the same namespace again
// replaces its record and parts. It fails with ErrInvalid for a namespace
// that would change scope's, and as PutTree does.
func (e *Engine) PutFile(ctx context.Context, scope Scope, f File) (Object, error) {
	ns, err := scope.Namespace.Bind(f.Namespace)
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
