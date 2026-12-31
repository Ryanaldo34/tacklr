package engine

import (
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/session"
)

// TestCommit_aWakeToASessionNotInMemoryIsLoggedForItsNextRead: a step's
// wake to a session this process does not keep in memory goes to that
// session's log in the step's write, and the session is one the step
// starts, which reads the wake from its log.
func TestCommit_aWakeToASessionNotInMemoryIsLoggedForItsNextRead(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	e := New(Config{Ledger: L, Registry: registry.New(registry.Config{}), Addr: "proc"})
	ctx := t.Context()
	for _, id := range []session.ID{"parent", "child"} {
		if _, err := L.Append(ctx, e.newSession(id, ledger.Session{Root: "parent"}, newState(id, identity{}, nil), nil)); err != nil {
			t.Fatal(err)
		}
	}
	s, err := e.own(ctx, "parent")
	if err != nil {
		t.Fatal(err)
	}

	// Act
	start, _, err := s.commit(ctx, ledger.Write{Entries: []ledger.Entry{{Kind: kindStep}}}, nil, map[session.ID][]wake{"child": {said("hi")}})
	s.mu.Unlock()
	mail, mailErr := mailbox(ctx, L, "child", 0, math.MaxInt64)

	// Assert
	if err != nil || mailErr != nil || !slices.Equal(start, []session.ID{"child"}) || len(mail) != 1 || mail[0].Wake.Prompt.Text != "hi" {
		t.Fatalf("commit started %v (%v), the child's mailbox %+v (%v); want the child started with the prompt in its log", start, err, mail, mailErr)
	}
}

// TestLoad_aLogTheEngineDidNotWriteDoesNotLoad: a session whose state
// row, or a wake in its mailbox, the engine did not write does not load,
// and the error names the session.
func TestLoad_aLogTheEngineDidNotWriteDoesNotLoad(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		state json.RawMessage
		wake  json.RawMessage
	}{
		"its state": {state: json.RawMessage(`1`)},
		"a wake":    {state: json.RawMessage(`{}`), wake: json.RawMessage(`1`)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			L := memory.New()
			entries := []ledger.Entry{{Kind: kindStep, Changes: []ledger.RowChange{{Row: ledger.Row{Kind: rowEngine, Value: tc.state}}}}}
			if tc.wake != nil {
				entries = append(entries, ledger.Entry{Kind: kindWake, Value: tc.wake})
			}
			if _, err := L.Append(t.Context(), ledger.Write{ID: "s", Create: &ledger.Session{Root: "s"}, Entries: entries}); err != nil {
				t.Fatal(err)
			}
			s := &sess{e: &Engine{cfg: Config{Ledger: L}}, id: "s"}

			// Act
			err := s.load(t.Context())

			// Assert
			if err == nil || errors.Is(err, ledger.ErrNotFound) || !strings.Contains(err.Error(), "session s: ") {
				t.Fatalf("load %v; want the decode error naming the session", err)
			}
		})
	}
}
