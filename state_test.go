package tacklr_test

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// TestRows_loadBackAsTheStateTheyWrite: the rows that take an empty
// State to one with every part load back as that State, and a State with
// one more message writes only that message's row, and its count's.
func TestRows_loadBackAsTheStateTheyWrite(t *testing.T) {
	t.Parallel()
	var rest brain.Rest
	if err := json.Unmarshal([]byte(`{"refs":[{"id":"6f1c0c34-6a46-4e4c-9a55-1d5f0d0e5c11","score":0.5}]}`), &rest); err != nil {
		t.Fatal(err)
	}
	st := tacklr.State{
		Window:      []*message.Message{userMsg("goal"), {Role: message.RoleAssistant, Content: "on it"}},
		Values:      map[string]json.RawMessage{"tier": json.RawMessage(`"pro"`)},
		Todos:       []tacklr.Todo{{Title: "check", Status: tacklr.TodoStatusInProgress}},
		Document:    "plan",
		Count:       tacklr.TokenCount{Tokens: 40, Messages: 2},
		Permissions: map[string]session.PermissionOption{"gate": session.AllowAlways},
		Rests:       map[string]brain.Rest{"search": rest},
	}
	next := st
	next.Window = append(slices.Clone(st.Window), userMsg("more"))
	next.Count = tacklr.TokenCount{Tokens: 50, Messages: 3}

	var rows []session.Row
	for _, c := range tacklr.Rows(tacklr.State{}, st) {
		rows = append(rows, c.Row)
	}
	loaded, err := tacklr.LoadState(rows)
	var appended []string
	for _, c := range tacklr.Rows(st, next) {
		appended = append(appended, c.Kind+" "+c.Key)
	}

	if err != nil || !reflect.DeepEqual(loaded, st) {
		t.Fatalf("loaded %+v (%v); want %+v", loaded, err, st)
	}
	if !slices.Equal(appended, []string{"count ", "message 00000002"}) {
		t.Fatalf("rows of an appended message %q; want its row and the count's", appended)
	}
}

// TestRows_deleteWhatTheNextStateNoLongerHolds: a State whose window,
// count, plan and user state shrank deletes the rows of what it dropped,
// and writes nothing for what it shares.
func TestRows_deleteWhatTheNextStateNoLongerHolds(t *testing.T) {
	t.Parallel()
	// Arrange
	goal := userMsg("goal")
	prev, err := tacklr.LoadState([]session.Row{{Kind: "count", Value: []byte(`{"tokens":9,"messages":3}`)}})
	if err != nil {
		t.Fatal(err)
	}
	prev.Window = []*message.Message{goal, userMsg("b"), userMsg("c")}
	prev.Values = map[string]json.RawMessage{"k": json.RawMessage(`1`), "old": json.RawMessage(`2`)}
	prev.Todos, prev.Document = []tacklr.Todo{{Title: "a"}, {Title: "b"}}, "plan"
	next := tacklr.State{Window: []*message.Message{goal}, Values: map[string]json.RawMessage{"k": json.RawMessage(`1`)}, Todos: []tacklr.Todo{{Title: "a"}}}

	// Act
	rows := tacklr.Rows(prev, next)

	// Assert
	var got []string
	for _, r := range rows {
		got = append(got, fmt.Sprintf("%s %s %v", r.Kind, r.Key, r.Delete))
	}
	want := []string{"count  true", "message 00000001 true", "message 00000002 true", "plan  true", "state old true", "todo 00000001 true"}
	if !slices.Equal(got, want) {
		t.Fatalf("rows %q; want %q", got, want)
	}
}

// TestLoadState_refusesRowsItCannotRead: a corrupt message or row, an
// invalid window, or a row of a kind it does not know is not a State.
func TestLoadState_refusesRowsItCannotRead(t *testing.T) {
	t.Parallel()
	for name, row := range map[string]session.Row{
		"a corrupt message":        {Kind: "message", Key: "00000000", Value: []byte("x")},
		"an invalid window":        {Kind: "message", Key: "00000000", Value: []byte(`{"role":"nobody"}`)},
		"a corrupt count":          {Kind: "count", Value: []byte("x")},
		"a corrupt todo":           {Kind: "todo", Key: "00000000", Value: []byte("x")},
		"a corrupt permission":     {Kind: "permission", Key: "gate", Value: []byte("x")},
		"a corrupt rest":           {Kind: "rest", Key: "search", Value: []byte("x")},
		"a row of an unknown kind": {Kind: "bogus", Value: []byte("x")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := tacklr.LoadState([]session.Row{row})

			if err == nil {
				t.Fatalf("rows with %s loaded", name)
			}
		})
	}
}

// TestValidateMessages_refusesAMessageAModelCannotRead: a nil message, a
// call result on a message that is not a tool's, a tool message with no
// call, or an unknown role is not a valid window.
func TestValidateMessages_refusesAMessageAModelCannotRead(t *testing.T) {
	t.Parallel()
	for name, m := range map[string]*message.Message{
		"nil":                        nil,
		"a user message with a call": {Role: message.RoleUser, ToolCallID: "c1"},
		"a tool result of no call":   {Role: message.RoleTool, Content: "x"},
		"an unknown role":            {Role: "nobody"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := tacklr.ValidateMessages([]*message.Message{m})

			if err == nil {
				t.Fatalf("%s is a valid window", name)
			}
		})
	}
}
