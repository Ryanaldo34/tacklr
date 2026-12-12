package agenthost_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
)

// TestFormatPlan_numbersEachTodoWithItsStatusAndDescription: a plan reads
// numbered, each todo with its status, and its description when it has
// one.
func TestFormatPlan_numbersEachTodoWithItsStatusAndDescription(t *testing.T) {
	t.Parallel()

	got := agenthost.FormatPlan([]agenthost.Todo{{Title: "Look", Status: agenthost.TodoCompleted}, {Title: "Ship", Status: agenthost.TodoInProgress, Description: "finish"}})

	if want := "Active plan (2 todos):\n1. [completed] Look\n2. [in_progress] Ship\n   Description: finish"; got != want {
		t.Fatalf("plan = %q, want %q", got, want)
	}
}
