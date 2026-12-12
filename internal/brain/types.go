package brain

import (
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// Coarse categories for errors.Is. Wrap a specific message at the call site
// (fmt.Errorf("…: %w", ErrInvalid)) instead of adding a sentinel per situation.
var (
	// ErrNotFound is returned when an object is missing, soft-deleted, or outside scope.
	ErrNotFound = errors.New("brain: object not found")
	// ErrInvalid groups validation failures (empty query, missing args, unknown kind).
	ErrInvalid = knowledge.ErrInvalid
	// ErrUnsupported groups missing backend capabilities (no writer, no graph, no listing).
	ErrUnsupported = errors.New("brain: unsupported")
	// ErrConflict is returned when another write changed the object first.
	// Nothing was written; retry from a fresh read.
	ErrConflict = errors.New("brain: conflict")
	// ErrGraphPut and ErrGraphRemove are graph write failures. The store row
	// is the source of truth: save again after fixing the graph.
	ErrGraphPut    = errors.New("brain: graph put")
	ErrGraphRemove = errors.New("brain: graph remove")
)

// Scope is the isolation every Engine and store call runs under. Only
// NewScope sets its namespace, which it validates, so no code path reads or
// writes across tenants by default. A Scope that NewScope did not build has
// none: it is no scope, and Engine and store calls need a built one. A scope sees an object when every
// scope attr is on the object (Namespace.Covers), so a broader scope sees
// objects with extra attrs.
//
// Principals are the caller's identities (user and group ids from the host's
// identity provider). An object with Readers is visible only to a scope that
// shares at least one principal with it. An object without Readers is visible
// to every scope that covers its namespace.
//
// SessionID is harness-owned and names the session whose saved windows
// (Engine.SaveSessionMessages) the scope reads. The model cannot set it.
type Scope struct {
	namespace  knowledge.Namespace
	Principals []string
	SessionID  string
}

// NewScope is the scope of namespace for principals, reading the saved
// windows of the session sessionID names (none for ""). It fails with
// ErrInvalid for an invalid namespace (knowledge.Namespace.Validate).
func NewScope(namespace knowledge.Namespace, principals []string, sessionID string) (Scope, error) {
	if err := namespace.Validate(); err != nil {
		return Scope{}, err
	}
	return Scope{namespace: namespace, Principals: principals, SessionID: sessionID}, nil
}

// Namespace is the namespace s reaches; empty for no scope.
func (s Scope) Namespace() knowledge.Namespace { return s.namespace }

// Session is s narrowed to the windows saved under the session id names:
// its namespace with the session attr (Namespace.ForSession), reading them.
func (s Scope) Session(id string) Scope {
	return Scope{namespace: s.namespace.ForSession(id), Principals: s.Principals, SessionID: id}
}

// scopeJSON is the JSON of a Scope.
type scopeJSON struct {
	Namespace  knowledge.Namespace `json:"namespace"`
	Principals []string            `json:"principals,omitempty"`
	SessionID  string              `json:"sessionId,omitempty"`
}

// MarshalJSON encodes s; no scope is null.
func (s Scope) MarshalJSON() ([]byte, error) {
	if s.namespace.Empty() {
		return []byte("null"), nil
	}
	return json.Marshal(scopeJSON{Namespace: s.namespace, Principals: s.Principals, SessionID: s.SessionID})
}

// UnmarshalJSON decodes a Scope that MarshalJSON encoded; null leaves s
// unchanged. It fails as NewScope does.
func (s *Scope) UnmarshalJSON(b []byte) error {
	var in *scopeJSON
	if err := json.Unmarshal(b, &in); err != nil || in == nil {
		return err
	}
	scope, err := NewScope(in.Namespace, in.Principals, in.SessionID)
	if err != nil {
		return err
	}
	*s = scope
	return nil
}

// CanRead reports whether obj is visible under s: s covers its namespace,
// obj has no Readers or shares a principal with s, and an object saved under
// a session (a namespace with the SessionTailName attr) only when
// s.SessionID names that session.
func (s Scope) CanRead(obj Object) bool {
	if !s.namespace.Covers(obj.Namespace) {
		return false
	}
	if sid, ok := obj.Namespace.Session(); ok && sid != s.SessionID {
		return false
	}
	if len(obj.Readers) == 0 {
		return true
	}
	return slices.ContainsFunc(obj.Readers, func(r string) bool { return slices.Contains(s.Principals, r) })
}

// Object is one row from the generic objects store (parent or part).
type Object struct {
	ID          uuid.UUID
	Kind        string
	Title       string
	Summary     string
	Properties  map[string]any
	Content     string
	ContentType string
	ParentID    *uuid.UUID
	Position    *int
	// Embedding is the dense vector stored on the row. Store search reads it
	// on parts. Parent embeddings are copied to the graph for FindObjects.
	Embedding []float32
	// EmbeddingModel names the model that made Embedding. Vector search only
	// compares rows from the query's model.
	EmbeddingModel string
	// Namespace is the ordered named isolation attrs stored on the row.
	Namespace knowledge.Namespace
	// Readers, when set, limits visibility to scopes holding one of these
	// principals (source ACLs, such as Drive or SharePoint sharing).
	Readers   []string
	CreatedAt time.Time
	UpdatedAt time.Time
	DeletedAt *time.Time
}

// IsPart reports whether the object has a parent containment link.
func (o Object) IsPart() bool {
	return o.ParentID != nil
}

// Rich maps a stored object to a rich reference.
func (o Object) Rich(includeContent bool) knowledge.RichObject {
	r := knowledge.RichObject{
		ID:          o.ID,
		Kind:        o.Kind,
		Title:       o.Title,
		Summary:     o.Summary,
		Properties:  o.Properties,
		ContentType: o.ContentType,
		ParentID:    o.ParentID,
		Position:    o.Position,
		CreatedAt:   o.CreatedAt,
		UpdatedAt:   o.UpdatedAt,
	}
	if includeContent {
		r.Content = o.Content
	}
	return r
}

// StringMatch is equality or match-any for a well-known string field.
type StringMatch struct {
	Eq string
	In []string
}

func (s StringMatch) set() bool { return s.Eq != "" || len(s.In) > 0 }

// values are the strings s matches.
func (s StringMatch) values() []string {
	if len(s.In) > 0 {
		return s.In
	}
	if s.Eq != "" {
		return []string{s.Eq}
	}
	return nil
}

// PropFilter is equality or match-any for one property.
type PropFilter struct {
	Eq any
	In []any
}

// Filter narrows retrieval. Well-known fields plus Props. Eq or list (In).
// A zero time bound is unset.
type Filter struct {
	Kind          StringMatch
	Title         StringMatch
	CreatedAfter  time.Time
	CreatedBefore time.Time
	UpdatedAfter  time.Time
	UpdatedBefore time.Time
	Props         map[string]PropFilter
}

func (f Filter) empty() bool {
	return !f.Kind.set() && !f.Title.set() && f.unbounded() && len(f.Props) == 0
}

func (f Filter) unbounded() bool {
	return f.CreatedAfter.IsZero() && f.CreatedBefore.IsZero() && f.UpdatedAfter.IsZero() && f.UpdatedBefore.IsZero()
}

// ScoredID is a candidate from a retrieval channel before fusion.
type ScoredID struct {
	ID        uuid.UUID
	Score     float64
	UpdatedAt time.Time
	ParentID  *uuid.UUID
	Title     string
	Content   string
	Position  *int
}
