package engine

import (
	"cmp"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// TestRows_loadBackAsTheStateTheyWrite: the rows that take an empty
// State to one with every part load back as that State, and the rows that
// take it on to a State whose window, plan, user state, permissions and
// rests changed or shrank, applied to them, load back as the next one.
func TestRows_loadBackAsTheStateTheyWrite(t *testing.T) {
	t.Parallel()
	// Arrange
	var rest brain.Rest
	if err := json.Unmarshal([]byte(`{"refs":[{"id":"6f1c0c34-6a46-4e4c-9a55-1d5f0d0e5c11","score":0.5}]}`), &rest); err != nil {
		t.Fatal(err)
	}
	goal := userMsg("goal")
	st := state{
		Window:      []*message.Message{goal, {Role: message.RoleAssistant, Content: "on it"}, userMsg("more")},
		Values:      map[string]json.RawMessage{"tier": json.RawMessage(`"pro"`)},
		Todos:       []agenthost.Todo{{Title: "check", Status: agenthost.TodoInProgress}},
		Document:    "plan",
		Count:       tokenCount{Tokens: 40, Messages: 3},
		Permissions: map[string]session.PermissionOption{"gate": session.AllowAlways},
		Rests:       map[string]brain.Rest{"search": rest},
		Scope:       brain.Scope{Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}}, Principals: []string{"alice"}},
	}
	next := state{
		Window:      []*message.Message{goal, userMsg("instead")},
		Values:      map[string]json.RawMessage{"k": json.RawMessage(`1`)},
		Permissions: map[string]session.PermissionOption{},
		Rests:       map[string]brain.Rest{},
		Scope:       st.Scope,
	}
	rows := map[[2]string]ledger.Row{}
	apply := func(prev, to state) (state, error) {
		for _, c := range stateRows(prev, to) {
			if c.Delete {
				delete(rows, [2]string{c.Kind, c.Key})
			} else {
				rows[[2]string{c.Kind, c.Key}] = c.Row
			}
		}
		keys := slices.SortedFunc(maps.Keys(rows), func(a, b [2]string) int { return cmp.Or(cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1])) })
		var ordered []ledger.Row
		for _, k := range keys {
			ordered = append(ordered, rows[k])
		}
		return loadState(ordered)
	}

	// Act
	loaded, err := apply(state{}, st)
	moved, movedErr := apply(st, next)

	// Assert
	if err != nil || !reflect.DeepEqual(loaded, st) {
		t.Fatalf("loaded %+v (%v); want %+v", loaded, err, st)
	}
	if movedErr != nil || !reflect.DeepEqual(moved, next) {
		t.Fatalf("loaded %+v (%v) after the next rows; want %+v", moved, movedErr, next)
	}
}
