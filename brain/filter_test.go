package brain_test

import (
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/brain"
)

// TestFilters_malformedInputIsInvalid: every malformed filter from the tool
// boundary is ErrInvalid.
func TestFilters_malformedInputIsInvalid(t *testing.T) {
	t.Parallel()
	plan := func(m map[string]any) error {
		f, err := brain.DecodeFilter(m)
		if err != nil {
			return err
		}
		_, err = f.Plan(nil)
		return err
	}
	for name, err := range map[string]error{
		"an empty key":                 plan(map[string]any{" ": "x"}),
		"a nested object":              plan(map[string]any{"stage": map[string]any{"nested": 1}}),
		"a missing kind":               plan(map[string]any{"kind": nil}),
		"a missing value":              plan(map[string]any{"stage": nil}),
		"an empty list":                plan(map[string]any{"stage": []any{}}),
		"a list of objects":            plan(map[string]any{"stage": []any{map[string]any{}}}),
		"a kind list with a number":    plan(map[string]any{"kind": []any{"Document", 1}}),
		"a title that is no string":    plan(map[string]any{"title": true}),
		"a date that is no string":     plan(map[string]any{"updated_after": 2024}),
		"a date in no known format":    plan(map[string]any{"created_before": "June 1st"}),
		"a key with no usable letters": plan(map[string]any{"!!": "x"}),
		"a key with a dash":            plan(map[string]any{"due-date": "x"}),
	} {
		if !errors.Is(err, brain.ErrInvalid) {
			t.Errorf("%s = %v, want ErrInvalid", name, err)
		}
	}
}
