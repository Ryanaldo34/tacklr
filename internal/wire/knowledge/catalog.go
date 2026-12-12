package knowledge

import "slices"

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

// RelationSpec is one relation an agent may link records with: its label,
// what it means, and the kinds each end may be. An empty From or To takes
// any kind.
type RelationSpec struct {
	Relation    string   `json:"relation"`
	Description string   `json:"description,omitempty"`
	From        []string `json:"from,omitempty"`
	To          []string `json:"to,omitempty"`
}
