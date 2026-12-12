package engine_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
)

// TestEngine_aLogItCannotReadIsNotRun: a session whose log the engine did
// not write is not run: a prompt, a status and a subscriber fail with the decode error of its state, a wake in its
// mailbox, a row of its State or of a kind it does not know, or an event, and so does a page of its
// events; a log with no state is not found, nor are the events of a
// session that is not there.
func TestEngine_aLogItCannotReadIsNotRun(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	ctx := t.Context()
	state := func(value string) ledger.Entry {
		return ledger.Entry{Kind: "step", Changes: []ledger.RowChange{{Row: ledger.Row{Kind: "engine", Value: json.RawMessage(value)}}}}
	}
	idle := state(`{"sessionId":"s","next":{"kind":"take","block":true}}`)
	row := idle
	row.Changes = append(row.Changes, ledger.RowChange{Row: ledger.Row{Kind: "message", Key: "0", Value: json.RawMessage(`1`)}})
	kind := idle
	kind.Changes = append(kind.Changes, ledger.RowChange{Row: ledger.Row{Kind: "bogus", Value: json.RawMessage(`1`)}})
	logs := map[session.ID][]ledger.Entry{
		"state": {state(`1`)},
		"wake":  {idle, {Kind: "wake", Value: json.RawMessage(`1`)}},
		"row":   {row},
		"kind":  {kind},
		"event": {idle, {Kind: "event", Value: json.RawMessage(`1`)}},
		"empty": nil,
	}
	for id, entries := range logs {
		if _, err := L.Append(ctx, ledger.Write{ID: id, Create: &ledger.Session{Root: id, Owner: "proc"}, Entries: entries}); err != nil {
			t.Fatal(err)
		}
	}
	e, _ := hostedWith(t, engine.Config{Ledger: L}, openaitest.ScriptedURL(t, nil), registrytest.Manifest(), registrytest.Tools{})

	// Act
	_, stateStatus := e.Status(ctx, "state")
	_, wakeStatus := e.Status(ctx, "wake")
	_, emptyStatus := e.Status(ctx, "empty")
	sub, err := e.Subscribe(ctx, "event", 0)
	if err != nil {
		t.Fatal(err)
	}
	for range sub.Events() {
	}
	_, eventsErr := e.Events(ctx, "event", 0, 0)
	unreadable := map[string]error{
		"a page of its events":  eventsErr,
		"a status of its state": stateStatus, "a status of its mailbox": wakeStatus,
		"a prompt of its state": e.Prompt(ctx, "state", session.Prompt{Text: "go"}), "a prompt of its mailbox": e.Prompt(ctx, "wake", session.Prompt{Text: "go"}),
		"a prompt of its State": e.Prompt(ctx, "row", session.Prompt{Text: "go"}), "a prompt of a row it does not know": e.Prompt(ctx, "kind", session.Prompt{Text: "go"}),
		"a subscriber": sub.Err(),
	}

	// Assert
	for name, err := range unreadable {
		if err == nil || errors.Is(err, ledger.ErrNotFound) || !strings.Contains(err.Error(), "session ") {
			t.Errorf("%s: %v; want the decode error naming the session", name, err)
		}
	}
	_, noEvents := e.Events(ctx, "nobody", 0, 0)
	if !errors.Is(emptyStatus, ledger.ErrNotFound) || !errors.Is(e.Prompt(ctx, "empty", session.Prompt{Text: "go"}), ledger.ErrNotFound) || !errors.Is(noEvents, ledger.ErrNotFound) {
		t.Fatalf("a log with no state: status %v; want not found", emptyStatus)
	}
}
