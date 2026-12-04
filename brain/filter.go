package brain

import (
	"cmp"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const (
	filterKind          = "kind"
	filterTitle         = "title"
	filterCreatedAfter  = "created_after"
	filterCreatedBefore = "created_before"
	filterUpdatedAfter  = "updated_after"
	filterUpdatedBefore = "updated_before"
)

// DecodeFilter maps a JSON object (tool boundary) onto Filter. It fails only
// on what Filter cannot hold: a kind or title that is not text, or a time
// that is not RFC3339 or YYYY-MM-DD. Filter.Plan checks the rest. Every
// failure wraps ErrInvalid.
func DecodeFilter(m map[string]any) (Filter, error) {
	var f Filter
	for key, val := range m {
		k := strings.TrimSpace(key)
		var err error
		switch k {
		case filterKind:
			f.Kind, err = decodeStringMatch(k, val)
		case filterTitle:
			f.Title, err = decodeStringMatch(k, val)
		case filterCreatedAfter:
			f.CreatedAfter, err = decodeFilterTime(k, val)
		case filterCreatedBefore:
			f.CreatedBefore, err = decodeFilterTime(k, val)
		case filterUpdatedAfter:
			f.UpdatedAfter, err = decodeFilterTime(k, val)
		case filterUpdatedBefore:
			f.UpdatedBefore, err = decodeFilterTime(k, val)
		default:
			if f.Props == nil {
				f.Props = map[string]PropFilter{}
			}
			if items, ok := val.([]any); ok {
				f.Props[k] = PropFilter{In: items}
			} else {
				f.Props[k] = PropFilter{Eq: val}
			}
		}
		if err != nil {
			return Filter{}, err
		}
	}
	return f, nil
}

func decodeStringMatch(key string, val any) (StringMatch, error) {
	switch v := val.(type) {
	case string:
		return StringMatch{Eq: v}, nil
	case []any:
		out := make([]string, len(v))
		for i, item := range v {
			s, ok := item.(string)
			if !ok || s == "" {
				return StringMatch{}, fmt.Errorf("%w: filter %q list[%d] must be a non-empty string", ErrInvalid, key, i)
			}
			out[i] = s
		}
		return StringMatch{In: out}, nil
	default:
		return StringMatch{}, fmt.Errorf("%w: filter %q must be a string or list of strings", ErrInvalid, key)
	}
}

func decodeFilterTime(key string, val any) (time.Time, error) {
	s, ok := val.(string)
	if !ok {
		return time.Time{}, fmt.Errorf("%w: filter %q: want RFC3339 string, got %T", ErrInvalid, key, val)
	}
	t, err := parseFilterTime(s)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: filter %q: %w", ErrInvalid, key, err)
	}
	return t, nil
}

// Plan validates f and compiles it into the conditions a backend applies.
// A property key is letters, digits and underscores, and its value a scalar
// or a non-empty list of scalars (any of them). With registered kinds in cat,
// every kind named must be registered, and a property filter needs kinds
// that each define the field with the value's type. Every failure wraps
// ErrInvalid.
func (f Filter) Plan(cat *KindCatalog) (FilterPlan, error) {
	closed := cat != nil && !cat.Empty()
	var specs []KindSpec
	var plan FilterPlan
	for _, name := range f.Kind.values() {
		if !closed {
			break
		}
		spec, ok := cat.Get(name)
		if !ok {
			return nil, fmt.Errorf("%w: unknown kind %q; kinds: %s", ErrInvalid, name, strings.Join(cat.RecordKinds(), ", "))
		}
		specs = append(specs, spec)
	}
	if f.Kind.set() {
		plan = append(plan, inCondition(FieldKind, f.Kind.values()))
	}
	if f.Title.set() {
		plan = append(plan, inCondition(FieldTitle, f.Title.values()))
	}
	for _, bound := range []FilterCondition{
		{Field: FieldCreatedAt, Op: OpGte, Time: f.CreatedAfter},
		{Field: FieldCreatedAt, Op: OpLt, Time: f.CreatedBefore},
		{Field: FieldUpdatedAt, Op: OpGte, Time: f.UpdatedAfter},
		{Field: FieldUpdatedAt, Op: OpLt, Time: f.UpdatedBefore},
	} {
		if !bound.Time.IsZero() {
			plan = append(plan, bound)
		}
	}
	for key, pf := range f.Props {
		if !validPropertyKey(key) {
			return nil, fmt.Errorf("%w: filter %q is not a valid property key", ErrInvalid, key)
		}
		list, values := len(pf.In) > 0, pf.In
		if !list {
			values = []any{pf.Eq}
		}
		for _, v := range values {
			if v == nil {
				return nil, fmt.Errorf("%w: filter %q value is required", ErrInvalid, key)
			}
			if !isFilterScalar(v) {
				return nil, fmt.Errorf("%w: filter %q has unsupported type %T", ErrInvalid, key, v)
			}
		}
		if closed && len(specs) == 0 {
			return nil, fmt.Errorf("%w: filter %q needs a kind; kinds: %s", ErrInvalid, key, strings.Join(cat.RecordKinds(), ", "))
		}
		for _, spec := range specs {
			fs, ok := spec.Field(key)
			if !ok {
				return nil, fmt.Errorf("%w: unknown filter %q for %s; filterable: %s", ErrInvalid, key, spec.Kind, cmp.Or(strings.Join(spec.fieldNames(), ", "), "none"))
			}
			if list && fs.Type == FieldTypeBoolean {
				return nil, fmt.Errorf("%w: filter %q does not support list values for boolean fields", ErrInvalid, key)
			}
			for _, v := range values {
				if err := checkFieldValue(v, fs.Type); err != nil {
					return nil, fmt.Errorf("%w: filter %q: %w", ErrInvalid, key, err)
				}
			}
		}
		plan = append(plan, FilterCondition{Field: key, Property: true, Op: OpIn, Values: values})
	}
	return plan, nil
}

// inCondition is the condition that field is one of values.
func inCondition(field string, values []string) FilterCondition {
	c := FilterCondition{Field: field, Op: OpIn, Values: make([]any, len(values))}
	for i, v := range values {
		c.Values[i] = v
	}
	return c
}

func isFilterScalar(v any) bool {
	switch v.(type) {
	case string, bool, float64, float32, int, int32, int64, json.Number:
		return true
	default:
		return false
	}
}

func parseFilterTime(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, fmt.Errorf("empty time")
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t, err = time.Parse(time.DateOnly, s)
		if err != nil {
			return time.Time{}, fmt.Errorf("want RFC3339 or YYYY-MM-DD: %w", err)
		}
	}
	return t.UTC(), nil
}

func valuesEqual(a, b any) bool {
	if a == nil || b == nil {
		return a == b
	}
	if sa, ok := a.(string); ok {
		sb, ok := b.(string)
		return ok && sa == sb
	}
	if ba, ok := a.(bool); ok {
		bb, ok := b.(bool)
		return ok && ba == bb
	}
	fa, ok := asFloat64(a)
	if !ok {
		return false
	}
	fb, ok := asFloat64(b)
	return ok && fa == fb
}

func asFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

// checkFieldValue checks a filter or property value against a registered field type.
func checkFieldValue(val any, t FieldType) error {
	switch t {
	case FieldTypeString:
		if _, ok := val.(string); !ok {
			return fmt.Errorf("want string, got %T", val)
		}
	case FieldTypeNumber:
		if _, ok := asFloat64(val); !ok {
			return fmt.Errorf("want number, got %T", val)
		}
	case FieldTypeBoolean:
		if _, ok := val.(bool); !ok {
			return fmt.Errorf("want boolean, got %T", val)
		}
	case FieldTypeDateTime:
		switch v := val.(type) {
		case string:
			_, err := parseFilterTime(v)
			return err
		case time.Time:
			if v.IsZero() {
				return fmt.Errorf("zero time")
			}
		default:
			return fmt.Errorf("want datetime string or time.Time, got %T", val)
		}
	}
	return nil
}
