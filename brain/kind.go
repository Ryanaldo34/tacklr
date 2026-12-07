package brain

import (
	"context"
	"fmt"
	"maps"
	"slices"
)

// FieldType is the closed set of property types for kind schemas.
type FieldType string

const (
	FieldTypeString   FieldType = "string"
	FieldTypeNumber   FieldType = "number"
	FieldTypeBoolean  FieldType = "boolean"
	FieldTypeDateTime FieldType = "datetime"
)

// FieldSpec describes one property on a kind (filters and Put validation).
type FieldSpec struct {
	Name        string    `json:"name"`
	Type        FieldType `json:"type"`
	Description string    `json:"description,omitempty"`
	Required    bool      `json:"required,omitempty"`
	Examples    []string  `json:"examples,omitempty"`   // documentation only; not enforced
	Enum        []string  `json:"enum,omitempty"`       // closed set for string fields; enforced on Put
	SkipIndex   bool      `json:"skip_index,omitempty"` // omit from entity index text; still stored and filterable
}

// KindSpec is a host-defined kind of knowledge object. Agents read it as
// JSON when they open an object of the kind.
type KindSpec struct {
	Kind        string      `json:"kind"`
	Description string      `json:"description,omitempty"`
	IsParent    bool        `json:"is_parent"`
	IsPart      bool        `json:"is_part"`
	Fields      []FieldSpec `json:"fields,omitempty"`
}

// Field returns the named field when present.
func (s KindSpec) Field(name string) (FieldSpec, bool) {
	for _, f := range s.Fields {
		if f.Name == name {
			return f, true
		}
	}
	return FieldSpec{}, false
}

// KindCatalog is an engine's registered kinds by name, fixed when NewEngine
// builds it. Empty is open mode: an object may have any kind.
type KindCatalog map[string]KindSpec

// RecordKinds are the registered kinds a record can have (not part kinds),
// sorted: the kinds a search or a save names.
func (c KindCatalog) RecordKinds() []string {
	var out []string
	for name, spec := range c {
		if !spec.IsPart {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// newKindCatalog validates specs into a catalog. It fails on an invalid
// or a repeated kind.
func newKindCatalog(specs []KindSpec) (KindCatalog, error) {
	out := make(KindCatalog, len(specs))
	for _, s := range specs {
		if err := s.Validate(); err != nil {
			return nil, err
		}
		if _, dup := out[s.Kind]; dup {
			return nil, fmt.Errorf("brain: duplicate kind %q", s.Kind)
		}
		out[s.Kind] = s
	}
	return out, nil
}

// Validate checks that spec names a kind and that each field has a unique
// property key that is not reserved for the object or the core filters, a
// known type, and an enum only on a string field.
func (spec KindSpec) Validate() error {
	if spec.Kind == "" {
		return fmt.Errorf("brain: kind is required")
	}
	seen := make(map[string]struct{}, len(spec.Fields))
	for _, f := range spec.Fields {
		if !validPropertyKey(f.Name) {
			return fmt.Errorf("brain: kind %q field %q is not a valid property key", spec.Kind, f.Name)
		}
		switch f.Name {
		case filterKind, filterTitle, filterCreatedAfter, filterCreatedBefore, filterUpdatedAfter, filterUpdatedBefore, "summary", "content":
			return fmt.Errorf("brain: kind %q field %q is reserved", spec.Kind, f.Name)
		}
		switch f.Type {
		case FieldTypeString, FieldTypeNumber, FieldTypeBoolean, FieldTypeDateTime:
		default:
			return fmt.Errorf("brain: kind %q field %q: unknown type %q", spec.Kind, f.Name, f.Type)
		}
		if _, dup := seen[f.Name]; dup {
			return fmt.Errorf("brain: kind %q: duplicate field %q", spec.Kind, f.Name)
		}
		seen[f.Name] = struct{}{}
		if len(f.Enum) > 0 && f.Type != FieldTypeString {
			return fmt.Errorf("brain: kind %q field %q: enum is only valid on string fields", spec.Kind, f.Name)
		}
	}
	return nil
}

// PersistKinds validates specs and upserts them into the store's kind
// registry, which a host reads back with Store.ListKinds for WithKinds.
func PersistKinds(ctx context.Context, store Store, specs ...KindSpec) error {
	catalog, err := newKindCatalog(specs)
	if err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(catalog)) {
		if err := store.PutKind(ctx, catalog[name]); err != nil {
			return fmt.Errorf("brain: persist kind %q: %w", name, err)
		}
	}
	return nil
}

// fieldNames is the spec's field names, sorted.
func (s KindSpec) fieldNames() []string {
	out := make([]string, len(s.Fields))
	for i, f := range s.Fields {
		out[i] = f.Name
	}
	slices.Sort(out)
	return out
}
