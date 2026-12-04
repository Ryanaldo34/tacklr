package brain

import (
	"slices"
	"strconv"
	"strings"
	"time"
)

// FilterPlan is a Filter that Filter.Plan validated, as the conditions a
// backend applies: an object passes when it meets every one. A backend
// evaluates it in process with Match, or translates the conditions into its
// own query language (brain/postgres does so for SQL).
type FilterPlan []FilterCondition

// FilterCondition is one condition of a FilterPlan.
type FilterCondition struct {
	// Field is FieldKind, FieldTitle, FieldCreatedAt, FieldUpdatedAt, or a
	// property key when Property is set.
	Field    string `json:"field"`
	Property bool   `json:"property,omitempty"`
	// Op is OpIn (any of Values), or OpGte or OpLt (against Time). Values
	// keep their JSON types: a property matches only a value of the same
	// type (string, bool, or a number compared as float64).
	Op     string    `json:"op"`
	Values []any     `json:"values,omitempty"`
	Time   time.Time `json:"time,omitzero"`
}

// Filter condition fields and operators.
const (
	FieldKind      = "kind"
	FieldTitle     = "title"
	FieldCreatedAt = "created_at"
	FieldUpdatedAt = "updated_at"

	OpIn  = "in"
	OpGte = "gte"
	OpLt  = "lt"
)

// FilterValueKey is the canonical typed form of a scalar filter or property
// value: values a filter treats as equal (the same string, the same bool, or
// numbers equal as float64) have equal keys, and values of other types never
// do. A backend can index property values by key to match filters natively.
// A non-scalar value has no key.
func FilterValueKey(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return "s:" + x, true
	case bool:
		return "b:" + strconv.FormatBool(x), true
	}
	if f, ok := asFloat64(v); ok {
		return "n:" + strconv.FormatFloat(f, 'g', -1, 64), true
	}
	return "", false
}

// Match reports whether obj meets every condition.
func (p FilterPlan) Match(obj Object) bool {
	return !slices.ContainsFunc(p, func(c FilterCondition) bool { return !c.match(obj) })
}

func (c FilterCondition) match(obj Object) bool {
	var got any
	switch {
	case c.Property:
		v, ok := obj.Properties[c.Field]
		if !ok {
			return false
		}
		got = v
	case c.Field == FieldKind:
		got = obj.Kind
	case c.Field == FieldTitle:
		got = obj.Title
	case c.Field == FieldCreatedAt:
		return c.matchTime(obj.CreatedAt)
	default:
		return c.matchTime(obj.UpdatedAt)
	}
	return slices.ContainsFunc(c.Values, func(want any) bool { return valuesEqual(got, want) })
}

func (c FilterCondition) matchTime(t time.Time) bool {
	if c.Op == OpGte {
		return !t.Before(c.Time)
	}
	return t.Before(c.Time)
}

// validPropertyKey reports whether k is a non-empty run of letters, digits
// and underscores: a property key a filter can name, and safe in SQL.
func validPropertyKey(k string) bool { return k != "" && sanitizeJSONKey(k) == k }

func sanitizeJSONKey(k string) string {
	return strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			return r
		}
		return -1
	}, k)
}
