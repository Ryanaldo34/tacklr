package engine_test

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/session"
)

// TestEngine_aPromptIsTakenOnceByItsNumber: a prompt with the Number of
// one the session took, as a queue redelivers it, does nothing, before
// and after the session is read again from its log; one past the next is
// a *PromptError naming how many it took; an interrupt of an earlier
// prompt's turn does nothing.
func TestEngine_aPromptIsTakenOnceByItsNumber(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests atomic.Int32
	L := memory.New()
	model := caller(t, "none", &requests)
	before, _ := hostedWith(t, engine.Config{Ledger: L}, model, tacklr.AgentHost{})
	id := create(t, before, session.Create{})
	ctx := t.Context()
	again := func(e *engine.Engine, n int) func() error {
		return func() error {
			if err := e.Prompt(ctx, id, session.Prompt{Number: n - 1, Text: "hi"}); err != nil {
				return err
			}
			return e.Prompt(ctx, id, session.Prompt{Number: n, Text: "hi"})
		}
	}
	turn(t, before, id, func() error { return before.Prompt(ctx, id, session.Prompt{Number: 1, Text: "hi"}) })
	turn(t, before, id, again(before, 2))
	if err := before.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	after, _ := hostedWith(t, engine.Config{Ledger: L}, model, tacklr.AgentHost{})

	// Act
	turn(t, after, id, again(after, 3))
	skipped := after.Prompt(ctx, id, session.Prompt{Number: 5, Text: "hi"})
	head, headErr := after.Head(ctx, id)
	late := after.Interrupt(ctx, id, session.Interrupt{Prompt: 2})
	headAfter, afterErr := after.Head(ctx, id)

	// Assert
	if n := requests.Load(); n != 3 {
		t.Fatalf("the model was asked %d times; want once for each of the three prompts", n)
	}
	if e, ok := errors.AsType[*engine.PromptError](skipped); !ok || e.Number != 5 || e.Took != 3 {
		t.Fatalf("prompt 5 after 3 %v; want a *PromptError that took 3", skipped)
	}
	if err := errors.Join(headErr, late, afterErr); err != nil || headAfter != head {
		t.Fatalf("a late interrupt %v moved the log from %d to %d; want it unchanged", err, head, headAfter)
	}
}
