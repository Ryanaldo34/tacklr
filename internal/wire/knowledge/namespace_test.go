package knowledge_test

import (
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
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
		if _, err := knowledge.ParseNamespace(kv...); err == nil {
			t.Errorf("parse %v succeeded, want an error", kv)
		}
	}
}

// TestNamespace_bindNarrowsTheHostCeiling: a call namespace adds attrs to the
// host ceiling or repeats them; an empty call keeps the ceiling; a call that
// changes a ceiling attr or an empty ceiling fails.
func TestNamespace_bindNarrowsTheHostCeiling(t *testing.T) {
	t.Parallel()
	org := namespace(t, "org", "acme")

	narrowed, narrowErr := org.Bind(namespace(t, "org", "acme", "workspace", "west"))
	kept, keptErr := org.Bind(nil)
	_, otherErr := org.Bind(namespace(t, "org", "other"))
	_, badCeilingErr := knowledge.Namespace{}.Bind(org)

	if narrowErr != nil || !narrowed.Equal(namespace(t, "org", "acme", "workspace", "west")) {
		t.Errorf("bind a workspace = %v %v, want the org's workspace", narrowed, narrowErr)
	}
	if keptErr != nil || !kept.Equal(org) {
		t.Errorf("bind nothing = %v %v, want the ceiling", kept, keptErr)
	}
	if !errors.Is(otherErr, knowledge.ErrInvalid) || !errors.Is(badCeilingErr, knowledge.ErrInvalid) {
		t.Errorf("bind another org = %v, under no ceiling = %v, want ErrInvalid", otherErr, badCeilingErr)
	}
}

// namespace is the namespace of the name and value pairs nv.
func namespace(t *testing.T, nv ...string) knowledge.Namespace {
	t.Helper()
	ns, err := knowledge.ParseNamespace(nv...)
	if err != nil {
		t.Fatal(err)
	}
	return ns
}

// FuzzNamespaceKey: distinct valid namespaces never share a Key.
func FuzzNamespaceKey(f *testing.F) {
	f.Add("a", "x", "b", "y", "a", "x.y", "", "")
	f.Add("org", "acme", "", "", "org", "acme", "team", "x")
	f.Add("a=b", "c", "", "", "a", "b=c", "", "")
	f.Add("a", "x", "b", "y", "c", "x", "d", "y")
	f.Fuzz(func(t *testing.T, n1, v1, n2, v2, n3, v3, n4, v4 string) {
		parse := func(nv ...string) (knowledge.Namespace, bool) {
			if nv[2] == "" && nv[3] == "" {
				nv = nv[:2]
			}
			ns, err := knowledge.ParseNamespace(nv...)
			return ns, err == nil
		}
		a, okA := parse(n1, v1, n2, v2)
		b, okB := parse(n3, v3, n4, v4)
		if !okA || !okB {
			t.Skip()
		}

		if a.Key() != a.Clone().Key() {
			t.Fatalf("Key of %v is not stable", a)
		}
		if a.Equal(b) != (a.Key() == b.Key()) {
			t.Fatalf("namespaces %v and %v: equal %v, keys %q and %q", a, b, a.Equal(b), a.Key(), b.Key())
		}
	})
}
