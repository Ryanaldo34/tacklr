package brain

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// newKindCatalog validates specs into a catalog. It fails on an invalid
// or a repeated kind.
func newKindCatalog(specs []knowledge.KindSpec) (knowledge.KindCatalog, error) {
	out := make(knowledge.KindCatalog, len(specs))
	for _, s := range specs {
		if err := validateKind(s); err != nil {
			return nil, err
		}
		if _, dup := out[s.Kind]; dup {
			return nil, fmt.Errorf("brain: duplicate kind %q", s.Kind)
		}
		out[s.Kind] = s
	}
	return out, nil
}

// validateKind checks that spec names a kind and that each field has a unique
// property key that is not reserved for the object or the core filters, a
// known type, and an enum only on a string field.
func validateKind(spec knowledge.KindSpec) error {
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
		case knowledge.FieldTypeString, knowledge.FieldTypeNumber, knowledge.FieldTypeBoolean, knowledge.FieldTypeDateTime:
		default:
			return fmt.Errorf("brain: kind %q field %q: unknown type %q", spec.Kind, f.Name, f.Type)
		}
		if _, dup := seen[f.Name]; dup {
			return fmt.Errorf("brain: kind %q: duplicate field %q", spec.Kind, f.Name)
		}
		seen[f.Name] = struct{}{}
		if len(f.Enum) > 0 && f.Type != knowledge.FieldTypeString {
			return fmt.Errorf("brain: kind %q field %q: enum is only valid on string fields", spec.Kind, f.Name)
		}
	}
	return nil
}

// PersistKinds validates specs and upserts them into the store's kind
// registry, which a host reads back with Store.ListKinds for Config.Kinds.
func PersistKinds(ctx context.Context, store Store, specs ...knowledge.KindSpec) error {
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

// fieldNames is s's field names, sorted.
func fieldNames(s knowledge.KindSpec) []string {
	out := make([]string, len(s.Fields))
	for i, f := range s.Fields {
		out[i] = f.Name
	}
	slices.Sort(out)
	return out
}
