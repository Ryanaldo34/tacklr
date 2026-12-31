package brain_test

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/engine/internal/brain/storetest"
)

// TestScope_aScopeNeedsAValidNamespace: building or decoding a scope with
// an invalid namespace is ErrInvalid.
func TestScope_aScopeNeedsAValidNamespace(t *testing.T) {
	t.Parallel()
	var decoded brain.Scope

	_, builtErr := brain.NewScope(nil, []string{"user:ann"}, "s1")
	decodedErr := json.Unmarshal([]byte(`{"namespace":[{"name":"org","value":"ac.me"}]}`), &decoded)

	if !errors.Is(builtErr, brain.ErrInvalid) || !errors.Is(decodedErr, brain.ErrInvalid) {
		t.Errorf("build = %v, decode = %v, want ErrInvalid", builtErr, decodedErr)
	}
}

// TestScope_aScopeDecodesAsItWasEncoded: a scope decodes from its JSON
// with its namespace, principals and session, and no scope decodes as none.
func TestScope_aScopeDecodesAsItWasEncoded(t *testing.T) {
	t.Parallel()
	built := storetest.Scope(t, storetest.Namespace(t, "org", "acme", "team", "west"), "user:ann")
	built.SessionID = "s1"
	var scope, none brain.Scope

	encoded, err := json.Marshal(built)
	if err != nil {
		t.Fatal(err)
	}
	scopeErr := json.Unmarshal(encoded, &scope)
	noneJSON, _ := json.Marshal(brain.Scope{})
	noneErr := json.Unmarshal(noneJSON, &none)

	if scopeErr != nil || !scope.Namespace().Equal(built.Namespace()) || !slices.Equal(scope.Principals, built.Principals) || scope.SessionID != "s1" {
		t.Errorf("decoded %s = %+v %v, want %+v", encoded, scope, scopeErr, built)
	}
	if noneErr != nil || !none.Namespace().Empty() {
		t.Errorf("decoded %s = %+v %v, want no scope", noneJSON, none, noneErr)
	}
}
