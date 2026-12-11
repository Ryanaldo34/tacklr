package brain

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// Save upserts a knowledge object under scope.
// Catalog non-empty → ValidateObject. Namespace filled from scope when missing;
// a namespace outside scope is invalid. A part's parent must be visible under
// scope. ID generated when nil. An id already held by a row outside scope
// returns ErrNotFound and changes nothing. Save refuses objects that already
// have DeletedAt set.
// The store indexes the object's text (and embeds it when it has an
// Embedder); an embedding failure fails the Save. A record then goes to the
// graph, which upserts its node and keeps its edges. If the graph write
// fails after the store write, the store row remains (source of truth) and
// the write is still audited; Save again after fixing the graph.
func (e *Engine) Save(ctx context.Context, scope Scope, obj Object) (Object, error) {
	if err := checkScope(ctx, scope.Namespace); err != nil {
		return Object{}, err
	}
	in, err := e.preparePut(ctx, scope, obj)
	if err != nil {
		return Object{}, err
	}
	stored, err := e.store.Put(ctx, scope, in)
	if err != nil {
		return Object{}, err
	}
	if err := e.committed(ctx, scope, AuditEvent{Op: AuditPut, ObjectIDs: []uuid.UUID{stored.ID}}, e.putGraph(ctx, stored, in.Text)); err != nil {
		return Object{}, err
	}
	return stored, nil
}

// committed audits a write the store has committed, whatever graphErr, the
// result of its graph write, is, and returns both errors.
func (e *Engine) committed(ctx context.Context, scope Scope, ev AuditEvent, graphErr error) error {
	return errors.Join(graphErr, e.record(ctx, scope, ev))
}

// SoftDelete marks an object and its parts deleted. A record leaves the
// graph first, so a graph failure keeps the store row. If the store
// SoftDelete then fails, Save puts the record back in the graph.
func (e *Engine) SoftDelete(ctx context.Context, scope Scope, id uuid.UUID) error {
	if err := checkScope(ctx, scope.Namespace); err != nil {
		return err
	}
	obj, err := e.store.Get(ctx, scope, id)
	if err != nil {
		return err
	}
	if obj.ParentID == nil && e.graph != nil {
		if err := e.graph.Remove(ctx, id); err != nil {
			return fmt.Errorf("%w: %w", ErrGraphRemove, err)
		}
	}
	if err := e.store.SoftDelete(ctx, scope, id, time.Now().UTC()); err != nil {
		return err
	}
	return e.record(ctx, scope, AuditEvent{Op: AuditDelete, ObjectIDs: []uuid.UUID{id}})
}

// PurgeDeleted hard-deletes objects under scope that were soft-deleted
// before cutoff (retention). It returns how many rows it removed.
func (e *Engine) PurgeDeleted(ctx context.Context, scope Scope, before time.Time) (int, error) {
	if err := checkScope(ctx, scope.Namespace); err != nil {
		return 0, err
	}
	n, err := e.store.PurgeDeleted(ctx, scope, before)
	if err != nil {
		return 0, err
	}
	return n, e.record(ctx, scope, AuditEvent{Op: AuditPurge, Count: n})
}

// Erase hard-deletes everything under scope (erasure requests, tenant
// offboarding, and a session's saved windows under Namespace.ForSession):
// the graph first, by scope, then the store. Readers do not limit Erase.
// The graph's erase is idempotent, so a failure leaves the store intact and
// calling Erase again finishes the erase everywhere.
func (e *Engine) Erase(ctx context.Context, scope Scope) error {
	if err := checkScope(ctx, scope.Namespace); err != nil {
		return err
	}
	if e.graph != nil {
		if err := e.graph.Erase(ctx, scope); err != nil {
			return fmt.Errorf("%w: %w", ErrGraphRemove, err)
		}
	}
	ids, err := e.store.Erase(ctx, scope)
	if err != nil {
		return err
	}
	return e.record(ctx, scope, AuditEvent{Op: AuditErase, ObjectIDs: ids, Count: len(ids)})
}

// putGraph puts a record in the graph (parts are not graph nodes).
func (e *Engine) putGraph(ctx context.Context, obj Object, text string) error {
	if obj.ParentID != nil || e.graph == nil {
		return nil
	}
	if err := e.graph.Put(ctx, Indexed{Object: obj, Text: text}); err != nil {
		return fmt.Errorf("%w: %w", ErrGraphPut, err)
	}
	return nil
}

// LinkRequest creates, updates or removes the edge From→To with Relation.
type LinkRequest struct {
	From, To uuid.UUID
	Relation string
	// Meta (note, status, role, …) describes the edge; the graph indexes
	// the note for Search.
	Meta   knowledge.EdgeMeta
	Remove bool
}

// Link creates or updates a non-containment edge between two visible
// records, or removes it when req.Remove is set (removing a missing edge
// succeeds). With WithRelations, a new edge's relation must be one of them,
// between records of the kinds it names. The edge takes the source
// record's namespace. Link needs a graph (ErrUnsupported without one).
func (e *Engine) Link(ctx context.Context, scope Scope, req LinkRequest) error {
	if err := checkScope(ctx, scope.Namespace); err != nil {
		return err
	}
	if e.graph == nil {
		return fmt.Errorf("%w: links need a graph", ErrUnsupported)
	}
	rel := req.Relation
	if req.From == uuid.Nil || req.To == uuid.Nil || rel == "" {
		return fmt.Errorf("%w: from, to, and relation are required", ErrInvalid)
	}
	if isContainment(rel) {
		return fmt.Errorf("%w: %q is containment, not a link; set the part's parent instead", ErrInvalid, rel)
	}
	var ends [2]Object
	for i, end := range []struct {
		id    uuid.UUID
		label string
	}{{req.From, "from"}, {req.To, "to"}} {
		obj, err := e.store.Get(ctx, scope, end.id)
		if err != nil {
			return fmt.Errorf("brain: link %s: %w", end.label, err)
		}
		if obj.ParentID != nil {
			return fmt.Errorf("%w: link %s must be a record, not a part", ErrInvalid, end.label)
		}
		ends[i] = obj
	}
	if req.Remove {
		if err := e.graph.Unlink(ctx, req.From, req.To, rel); err != nil {
			return fmt.Errorf("brain: unlink: %w", err)
		}
		return e.record(ctx, scope, AuditEvent{Op: AuditUnlink, ObjectIDs: []uuid.UUID{req.From, req.To}})
	}
	if err := e.checkRelation(rel, ends[0].Kind, ends[1].Kind); err != nil {
		return err
	}
	meta := req.Meta
	now := time.Now().UTC()
	meta.CreatedAt, meta.UpdatedAt = cmp.Or(meta.CreatedAt, now), cmp.Or(meta.UpdatedAt, now)
	if err := e.graph.Link(ctx, GraphEdge{Namespace: ends[0].Namespace, From: req.From, To: req.To, RelationType: rel, Meta: meta}); err != nil {
		return fmt.Errorf("brain: link: %w", err)
	}
	return e.record(ctx, scope, AuditEvent{Op: AuditLink, ObjectIDs: []uuid.UUID{req.From, req.To}})
}

// preparePut fills defaults, validates obj against scope and the catalog,
// and shapes its index text. A part's parent must be visible under scope.
func (e *Engine) preparePut(ctx context.Context, scope Scope, obj Object) (Indexed, error) {
	if obj.ID == uuid.Nil {
		obj.ID = uuid.New()
	}
	if obj.Namespace.Empty() {
		obj.Namespace = scope.Namespace.Clone()
	}
	obj, err := e.prepare(obj)
	if err != nil {
		return Indexed{}, err
	}
	if !scope.Namespace.Covers(obj.Namespace) {
		return Indexed{}, fmt.Errorf("%w: object namespace %s is outside scope %s", ErrInvalid, obj.Namespace, scope.Namespace)
	}
	var parent *Object
	if obj.ParentID != nil {
		p, err := e.store.Get(ctx, scope, *obj.ParentID)
		if err != nil {
			return Indexed{}, fmt.Errorf("brain: parent %s: %w", *obj.ParentID, err)
		}
		if p.ParentID != nil {
			return Indexed{}, fmt.Errorf("%w: parent must be a first-class object", ErrInvalid)
		}
		parent = &p
	}
	return Indexed{Object: obj, Text: e.indexText(obj, parent)}, nil
}

// prepare stamps obj's times, clears what the store sets, and validates it
// against the catalog. It refuses a soft-deleted object.
func (e *Engine) prepare(obj Object) (Object, error) {
	if obj.DeletedAt != nil {
		return Object{}, fmt.Errorf("%w: put refuses soft-deleted objects; use SoftDelete", ErrInvalid)
	}
	now := time.Now().UTC()
	if obj.Properties == nil {
		obj.Properties = map[string]any{}
	}
	if obj.CreatedAt.IsZero() {
		obj.CreatedAt = now
	}
	obj.UpdatedAt = now
	obj.Embedding, obj.EmbeddingModel = nil, ""
	return obj, obj.Validate(e.kinds)
}

// IndexText joins non-empty title, summary, and content for corpus part embeds.
func (obj Object) IndexText() string {
	return joinNonEmpty("\n", obj.Title, obj.Summary, obj.Content)
}

// EntityIndexText is a first-class object's index text: its title, summary,
// the scalar properties spec does not skip as "key: value" lines in key
// order (store properties never), then its content, each trimmed and only
// when set.
func (obj Object) EntityIndexText(spec knowledge.KindSpec) string {
	parts := make([]string, 0, 8)
	if t := strings.TrimSpace(obj.Title); t != "" {
		parts = append(parts, t)
	}
	if s := strings.TrimSpace(obj.Summary); s != "" {
		parts = append(parts, s)
	}
	if len(obj.Properties) > 0 {
		keys := slices.Sorted(maps.Keys(obj.Properties))
		for _, k := range keys {
			if skipIndexProperty(k, spec) {
				continue
			}
			line := formatPropertyLine(k, obj.Properties[k])
			if line != "" {
				parts = append(parts, line)
			}
		}
	}
	if c := strings.TrimSpace(obj.Content); c != "" {
		parts = append(parts, c)
	}
	return strings.Join(parts, "\n")
}

func skipIndexProperty(name string, spec knowledge.KindSpec) bool {
	if name == PropVFSPath {
		return true
	}
	f, ok := spec.Field(name)
	return ok && f.SkipIndex
}

func formatPropertyLine(key string, v any) string {
	switch x := v.(type) {
	case string:
		if x = strings.TrimSpace(x); x == "" {
			return ""
		}
		return key + ": " + x
	case bool, float64, float32, int, int32, int64, json.Number:
		return key + ": " + fmt.Sprint(x)
	default:
		return ""
	}
}

func joinNonEmpty(sep string, parts ...string) string {
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return strings.Join(out, sep)
}

// capRunes returns s truncated to at most maxRunes (no ellipsis).
func capRunes(s string, maxRunes int) string {
	n := 0
	for i := range s {
		if n == maxRunes {
			return s[:i]
		}
		n++
	}
	return s
}

// indexText is a record's entity index text, or a part's text prefixed with
// its parent's title.
func (e *Engine) indexText(obj Object, parent *Object) string {
	if parent != nil {
		return joinNonEmpty("\n", parent.Title, obj.Title, obj.Summary, obj.Content)
	}
	spec := e.kinds[obj.Kind]
	return obj.EntityIndexText(spec)
}

// Validate checks an object against the kind catalog when non-empty.
func (obj Object) Validate(cat knowledge.KindCatalog) error {
	kind := obj.Kind
	if kind == "" {
		return fmt.Errorf("%w: object kind is required", ErrInvalid)
	}
	if err := obj.Namespace.Validate(); err != nil {
		return err
	}
	if len(cat) == 0 {
		return nil
	}
	spec, ok := cat[kind]
	if !ok {
		return fmt.Errorf("%w: kind %q is not registered", ErrInvalid, kind)
	}
	hasParent := obj.ParentID != nil
	switch {
	case spec.IsParent && !spec.IsPart && hasParent:
		return fmt.Errorf("%w: kind %q is a parent kind and must not have parent_id", ErrInvalid, spec.Kind)
	case spec.IsPart && !spec.IsParent && !hasParent:
		return fmt.Errorf("%w: kind %q is a part kind and requires parent_id", ErrInvalid, spec.Kind)
	}
	props := obj.Properties
	byName := make(map[string]knowledge.FieldSpec, len(spec.Fields))
	for _, f := range spec.Fields {
		byName[f.Name] = f
		if f.Required && props[f.Name] == nil {
			return fmt.Errorf("%w: required property %q is missing", ErrInvalid, f.Name)
		}
	}
	for name, v := range props {
		if v == nil {
			continue
		}
		f, ok := byName[name]
		if !ok {
			if name == PropVFSPath {
				continue
			}
			return fmt.Errorf("%w: property %q is not defined on kind %q", ErrInvalid, name, spec.Kind)
		}
		if err := checkFieldValue(v, f.Type); err != nil {
			return fmt.Errorf("%w: property %q: %w", ErrInvalid, name, err)
		}
		if s, ok := v.(string); ok && len(f.Enum) > 0 && !slices.Contains(f.Enum, s) {
			return fmt.Errorf("%w: property %q: value %q is not in enum", ErrInvalid, name, s)
		}
	}
	return nil
}

// PropVFSPath is the property that holds a file's virtual path on the
// object it was saved as. Any kind may carry it without a KindSpec field,
// and it stays out of the index text.
const PropVFSPath = "vfs_path"
