package brain

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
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
	Operators   []string  `json:"operators,omitempty"`  // always eq, or eq+in (see KindSpec.Normalize)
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

// newKindCatalog normalizes specs into a catalog. It fails on an invalid
// or a repeated kind.
func newKindCatalog(specs []KindSpec) (KindCatalog, error) {
	out := make(KindCatalog, len(specs))
	for _, s := range specs {
		ns, err := s.Normalize()
		if err != nil {
			return nil, err
		}
		if _, dup := out[ns.Kind]; dup {
			return nil, fmt.Errorf("brain: duplicate kind %q", ns.Kind)
		}
		out[ns.Kind] = ns
	}
	return out, nil
}

// Normalize validates a kind and fills default operators (eq / eq+in).
func (spec KindSpec) Normalize() (KindSpec, error) {
	spec.Kind = strings.TrimSpace(spec.Kind)
	if spec.Kind == "" {
		return KindSpec{}, fmt.Errorf("brain: kind is required")
	}
	if strings.Contains(spec.Kind, "/") || strings.Contains(spec.Kind, "..") {
		return KindSpec{}, fmt.Errorf("brain: kind %q must not contain '/' or '..'", spec.Kind)
	}
	spec.Description = strings.TrimSpace(spec.Description)

	seen := make(map[string]struct{}, len(spec.Fields))
	fields := make([]FieldSpec, 0, len(spec.Fields))
	for _, f := range spec.Fields {
		f.Name = strings.TrimSpace(f.Name)
		if f.Name == "" {
			return KindSpec{}, fmt.Errorf("brain: kind %q field: name is required", spec.Kind)
		}
		if isObjectColumn(f.Name) {
			return KindSpec{}, fmt.Errorf("brain: kind %q field: %q collides with an object column", spec.Kind, f.Name)
		}
		if isCoreFilterKey(f.Name) {
			return KindSpec{}, fmt.Errorf("brain: kind %q field: %q collides with a core filter key", spec.Kind, f.Name)
		}
		if sanitizeJSONKey(f.Name) != f.Name {
			return KindSpec{}, fmt.Errorf("brain: kind %q field: %q is not a valid property key", spec.Kind, f.Name)
		}
		switch f.Type {
		case FieldTypeString, FieldTypeNumber, FieldTypeBoolean, FieldTypeDateTime:
		case "":
			return KindSpec{}, fmt.Errorf("brain: kind %q field %q: type is required", spec.Kind, f.Name)
		default:
			return KindSpec{}, fmt.Errorf("brain: kind %q field %q: unknown type %q", spec.Kind, f.Name, f.Type)
		}
		if _, dup := seen[f.Name]; dup {
			return KindSpec{}, fmt.Errorf("brain: kind %q: duplicate field %q", spec.Kind, f.Name)
		}
		seen[f.Name] = struct{}{}
		enum, err := normalizeFieldEnum(spec.Kind, f)
		if err != nil {
			return KindSpec{}, err
		}
		f.Enum = enum
		if f.Type == FieldTypeBoolean {
			f.Operators = []string{"eq"}
		} else {
			f.Operators = []string{"eq", "in"}
		}
		fields = append(fields, f)
	}
	spec.Fields = fields
	return spec, nil
}

func normalizeFieldEnum(kind string, f FieldSpec) ([]string, error) {
	if len(f.Enum) == 0 {
		return nil, nil
	}
	if f.Type != FieldTypeString {
		return nil, fmt.Errorf("brain: kind %q field %q: enum is only valid on string fields", kind, f.Name)
	}
	out := make([]string, 0, len(f.Enum))
	seen := make(map[string]struct{}, len(f.Enum))
	for _, v := range f.Enum {
		v = strings.TrimSpace(v)
		if v == "" {
			return nil, fmt.Errorf("brain: kind %q field %q: enum value is required", kind, f.Name)
		}
		if _, dup := seen[v]; dup {
			return nil, fmt.Errorf("brain: kind %q field %q: duplicate enum value %q", kind, f.Name, v)
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out, nil
}

func isObjectColumn(k string) bool {
	switch k {
	case "title", "summary", "content":
		return true
	default:
		return false
	}
}

func isCoreFilterKey(k string) bool {
	switch k {
	case filterKind, filterTitle, filterCreatedAfter, filterCreatedBefore, filterUpdatedAfter, filterUpdatedBefore:
		return true
	default:
		return false
	}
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
