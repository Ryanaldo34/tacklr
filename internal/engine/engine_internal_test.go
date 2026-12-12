package engine

import (
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
)

// TestOwn_aSessionDroppedWhileACallerWaitsToLockItIsReadAgainForThatCaller:
// a session dropped from memory while a caller waits to lock it stays in
// memory, not owned, and the caller's own reads it again from the log.
func TestOwn_aSessionDroppedWhileACallerWaitsToLockItIsReadAgainForThatCaller(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	e, err := New(Config{Ledger: L, Registry: registry.New(registry.Config{}), Addr: "proc"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := L.Append(ctx, e.newSession("s", ledger.Session{Root: "s"}, newState("s", identity{}, nil), nil)); err != nil {
		t.Fatal(err)
	}
	held, err := e.own(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	waiting := e.await("s")

	// Act
	e.drop(held)
	held.mu.Unlock()
	e.locked(waiting)
	kept := e.sessions["s"] == waiting && !waiting.owned
	waiting.mu.Unlock()
	got, err := e.own(ctx, "s")
	got.mu.Unlock()

	// Assert
	if err != nil || !kept || got != held || !got.owned {
		t.Fatalf("own %v, kept %v, the same session %v, owned %v; want the waited-for session read again", err, kept, got == held, got.owned)
	}
}
