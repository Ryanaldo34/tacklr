package brain_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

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
