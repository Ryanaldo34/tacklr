package engine

import (
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/session"
)

// newEngine is an engine over a memory ledger, shut down with the test.
func newEngine(t *testing.T) *Engine {
	t.Helper()
	e, err := New(t.Context(), Config{Agent: tacklr.AgentOptions{Model: testkit.ScriptedModel(t, nil), MaxWindowSize: 8192}, Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Shutdown(t.Context()) })
	return e
}

// TestStartChild_aChildThatExistsRunsAsItIs: a start effect carried out
// again finds its child created, and runs it.
func TestStartChild_aChildThatExistsRunsAsItIs(t *testing.T) {
	t.Parallel()
	// Arrange
	e := newEngine(t)
	ident := Identity{Parent: "root", Task: true}
	task := Wake{Kind: WakePrompt, Prompt: Prompt{Text: "go"}}
	if err := e.startChild(t.Context(), "root", "root/c", ident, task); err != nil {
		t.Fatal(err)
	}

	// Act
	err := e.startChild(t.Context(), "root", "root/c", ident, task)

	// Assert
	if err != nil {
		t.Fatalf("start again = %v; want the child run", err)
	}
}

// TestWake_aSessionThatIsGoneIsNotAnError: a wake to a session that does
// not exist is dropped.
func TestWake_aSessionThatIsGoneIsNotAnError(t *testing.T) {
	t.Parallel()
	// Arrange
	e := newEngine(t)

	// Act
	err := e.wake(t.Context(), "gone", Wake{Kind: WakeCancel})

	// Assert
	if err != nil {
		t.Fatalf("wake = %v; want it dropped", err)
	}
}
