package engine

import (
	"math"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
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
	e, err := New(Config{Ledger: L, Registry: registry.New(registry.Config{}), Addr: "proc"})
	if err != nil {
		t.Fatal(err)
	}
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
