package tacklr_test

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// TestLoadState_theRowsEachStepChangedLoadAsTheSessionsState: the rows
// each step of a session changed, kept in a ledger, load as the State the
// steps left: its window and count, plan, user state, permission answers
// and search rests. A round's rows hold only the messages it added.
func TestLoadState_theRowsEachStepChangedLoadAsTheSessionsState(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithConfig(brain.EngineConfig{DefaultLimit: 1}))
	if err != nil {
		t.Fatal(err)
	}
	ns := storetest.Namespace(t, "org", "acme")
	for _, title := range []string{"fact one", "fact two"} {
		if _, err := eng.Save(ctx, brain.Scope{Namespace: ns}, brain.Object{Kind: "Fact", Title: title}); err != nil {
			t.Fatal(err)
		}
	}
	note := tacklr.NewTool(tacklr.ToolConfig{Name: "note", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		if _, err := cc.Park(choice()); err != nil {
			return "", err
		}
		cc.StateDelete("old")
		return "noted", cc.StateSet("k", "after")
	}})
	gate := tacklr.NewTool(tacklr.ToolConfig{Name: "gate", OnCall: []tacklr.OnCallFunc{tacklr.ToolPermissionOnCall}, Handler: func(context.Context) (string, error) { return "ok", nil }})
	model, _ := counted(t, windowTokens, []testkit.Chunk{calls(call("g1", "gate", "{}"), call("s1", "search", `{"query":"fact"}`), call("n1", "note", "{}"))})
	opts := tacklr.AgentOptions{Model: model, MaxWindowSize: 100000, Brain: eng, SearchNamespace: ns, Tools: []*tacklr.Tool{gate, note}}
	L := memory.New()
	if err := L.Create(ctx, ledger.Session{ID: "s", Root: "s"}, nil); err != nil {
		t.Fatal(err)
	}
	var tail session.Seq
	h := planned(t, "rows", opts, tacklr.Todo{Title: "check"}, tacklr.Todo{Title: "drop"})
	save := func() []string {
		t.Helper()
		var rows []ledger.RowChange
		rows, h.st = h.st.Changes()
		var err error
		if tail, err = L.Append(ctx, "s", "", []ledger.Entry{{Kind: "commit", Changes: rows}}); err != nil {
			t.Fatal(err)
		}
		var messages []string
		for _, r := range rows {
			if r.Kind == "message" {
				messages = append(messages, r.Key)
			}
		}
		return messages
	}
	save()
	r, err := h.Infer(ctx, newStream(t).out)
	if err != nil {
		t.Fatal(err)
	}
	r.Calls[0].Out = run(t, h, answered(r.Calls[0].In, `{"optionId":"allow-always"}`))
	r.Calls[1].Out = run(t, h, r.Calls[1].In)
	r.Calls[2].Out = run(t, h, answered(r.Calls[2].In, `{"selectionIdx":0}`))
	if err := h.Commit(ctx, tacklr.CommitIn{State: map[string]any{"tier": "pro", "old": true}, Round: r}, newStream(t).out); err != nil {
		t.Fatal(err)
	}
	save()
	before := len(h.st.Window)
	if _, err := runRound(t, h, call("e1", "edit_plan", `{"toDelete":["drop"]}`)); err != nil {
		t.Fatal(err)
	}
	added := save()

	rows, stateErr := L.State(ctx, "s", tail)
	loaded, err := tacklr.LoadState(rows)

	if stateErr != nil || err != nil || !reflect.DeepEqual(loaded, h.st) {
		t.Fatalf("loaded %+v (%v %v); want the State the steps left, %+v", loaded, stateErr, err, h.st)
	}
	if want := []string{fmt.Sprintf("%08d", before), fmt.Sprintf("%08d", before+1)}; !slices.Equal(added, want) {
		t.Fatalf("the last round's message rows %q; want its two messages %q", added, want)
	}
}

// TestLoadState_refusesRowsItCannotRead: a corrupt message or row, an
// invalid window, or a row of a kind it does not know is not a State.
func TestLoadState_refusesRowsItCannotRead(t *testing.T) {
	t.Parallel()
	for name, row := range map[string]ledger.Row{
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

			_, err := tacklr.LoadState([]ledger.Row{row})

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
