package memory_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/ledgertest"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/session"
)

func TestStore(t *testing.T) {
	t.Parallel()
	ledgertest.Run(t, func(*testing.T) ledger.Store { return memory.New() })
}

func TestStore_aFaultFailsEachCallItNamesWithItsErrorAndChangesNothing(t *testing.T) {
	t.Parallel()
	// Arrange
	down := errors.New("down")
	s := memory.New()
	ctx := context.Background()
	if _, err := s.Append(ctx, ledger.Write{ID: "s", Create: &ledger.Session{Root: "s", Owner: "proc"}, Entries: []ledger.Entry{{Kind: "k"}}}); err != nil {
		t.Fatal(err)
	}
	s.Fault = func(method string, id session.ID, writes []ledger.Write) error {
		if method == "Append" && writes[0].ID == "s" || id == "s" || method == "Owned" || method == "Unpublished" {
			return down
		}
		return nil
	}

	// Act
	_, appendErr := s.Append(ctx, ledger.Write{ID: "s", Entries: []ledger.Entry{{Kind: "k"}}})
	_, sessionErr := s.Session(ctx, "s")
	_, readErr := s.Read(ctx, "s", 1, 1)
	_, stateErr := s.State(ctx, "s", 1)
	_, ownedErr := s.Owned(ctx, "proc")
	publishErr := s.Publish(ctx, "s", 1)
	_, unpublishedErr := s.Unpublished(ctx, "proc")
	_, childrenErr := s.Children(ctx, "s")
	deleteErr := s.Delete(ctx, "s")
	s.Fault = nil
	got, err := s.Session(ctx, "s")

	// Assert
	for _, err := range []error{appendErr, sessionErr, readErr, stateErr, ownedErr, publishErr, unpublishedErr, childrenErr, deleteErr} {
		if !errors.Is(err, down) {
			t.Fatalf("a call failed with %v; want the fault's error", err)
		}
	}
	if err != nil || got.Tail != 1 || got.Published != 0 {
		t.Fatalf("session %+v %v; want it as the faults left it: one entry, none published", got, err)
	}
}
