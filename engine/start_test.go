package engine

import (
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/session"
)

// TestStartChild_aChildThatExistsIsTakenOver: a start step that runs again
// finds its child created, and takes it over.
func TestStartChild_aChildThatExistsIsTakenOver(t *testing.T) {
	t.Parallel()
	// Arrange
	e, err := New(Config{Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Shutdown(t.Context()) })
	ident := session.Identity{Parent: "root", Task: true}
	task := session.Wake{Kind: session.WakePrompt, Prompt: session.Prompt{Text: "go"}}
	if err := e.startChild("root", "root/c", ident, task); err != nil {
		t.Fatal(err)
	}

	// Act
	err = e.startChild("root", "root/c", ident, task)

	// Assert
	if err != nil {
		t.Fatalf("start again = %v; want the child taken over", err)
	}
}

// TestAct_aStepThatActsAndFailsStopsTheRun: a step that fails to act on
// another session or store logs nothing and stops the run with why.
func TestAct_aStepThatActsAndFailsStopsTheRun(t *testing.T) {
	t.Parallel()
	// Arrange
	down := errors.New("secrets down")
	r := &run{}
	done := make(chan struct{})

	// Act
	go func() {
		defer close(done)
		r.act(kindClean, func() error { return down })
	}()
	<-done

	// Assert
	if !errors.Is(r.stopped, down) {
		t.Fatalf("stopped with %v; want %v", r.stopped, down)
	}
}

// TestWake_aSessionThatIsGoneIsNotAnError: a wake to a session that does
// not exist is dropped.
func TestWake_aSessionThatIsGoneIsNotAnError(t *testing.T) {
	t.Parallel()
	// Arrange
	e, err := New(Config{Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc"})
	if err != nil {
		t.Fatal(err)
	}

	// Act
	err = e.wake("gone", session.Wake{Kind: session.WakeCancel})

	// Assert
	if err != nil {
		t.Fatalf("wake = %v; want it dropped", err)
	}
}
