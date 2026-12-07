package brain_test

import (
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/brain/storetest"
)

// TestParseNamespace_rejectsInvalid: a namespace with no attrs, uneven
// pairs, a name or value that is empty or holds a dot, or a repeated name is
// rejected.
func TestParseNamespace_rejectsInvalid(t *testing.T) {
	t.Parallel()
	cases := [][]string{
		{},
		{"org"},
		{"org", ""},
		{"org", "ac.me"},
		{"org", "acme", "org", "other"},
	}
	for _, kv := range cases {
		if _, err := brain.ParseNamespace(kv...); err == nil {
			t.Errorf("parse %v succeeded, want an error", kv)
		}
	}
}

// TestNamespace_bindNarrowsTheHostCeiling: a call namespace adds attrs to the
// host ceiling or repeats them; an empty call keeps the ceiling; a call that
// changes a ceiling attr or an empty ceiling fails.
func TestNamespace_bindNarrowsTheHostCeiling(t *testing.T) {
	t.Parallel()
	org := storetest.Namespace(t, "org", "acme")

	narrowed, narrowErr := org.Bind(storetest.Namespace(t, "org", "acme", "workspace", "west"))
	kept, keptErr := org.Bind(nil)
	_, otherErr := org.Bind(storetest.Namespace(t, "org", "other"))
	_, badCeilingErr := brain.Namespace{}.Bind(org)

	if narrowErr != nil || !narrowed.Equal(storetest.Namespace(t, "org", "acme", "workspace", "west")) {
		t.Errorf("bind a workspace = %v %v, want the org's workspace", narrowed, narrowErr)
	}
	if keptErr != nil || !kept.Equal(org) {
		t.Errorf("bind nothing = %v %v, want the ceiling", kept, keptErr)
	}
	if !errors.Is(otherErr, brain.ErrInvalid) || !errors.Is(badCeilingErr, brain.ErrInvalid) {
		t.Errorf("bind another org = %v, under no ceiling = %v, want ErrInvalid", otherErr, badCeilingErr)
	}
}
