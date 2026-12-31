package engine_test

import (
	"bytes"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/engine/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// TestEngine_aStepTheLedgerRefusedRunsAgainFromItsLog: a step whose
// entry the ledger refused stops the session's run, which runs again from
// its log: the model is asked again, and the turn ends with its next
// reply.
func TestEngine_aStepTheLedgerRefusedRunsAgainFromItsLog(t *testing.T) {
	t.Parallel()
	// Arrange
	L := refusing(func(_ session.ID, e ledger.Entry) bool {
		return e.Kind == "event" && bytes.Contains(e.Value, []byte("a refused answer"))
	})
	var answers atomic.Int32
	model := openaitest.ScriptedURL(t, func([]*message.Message) openaitest.Chunk {
		if answers.Add(1) == 1 {
			return openaitest.Text("a refused answer")
		}
		return openaitest.Text("done")
	})
	e, _ := hostedWith(t, engine.Config{Ledger: L}, model, registrytest.Manifest(), registrytest.Tools{})
	id := create(t, e, session.Create{})

	// Act
	end := last(prompt(t, e, id, "go"))
	st, err := e.Status(t.Context(), id)

	// Assert
	if end.Type != session.EventComplete || err != nil || st.Result != "done" || answers.Load() != 2 {
		t.Fatalf("end %+v, status %+v %v after %d answers; want the refused answer asked again, then the turn complete", end, st, err, answers.Load())
	}
}

// TestEngine_aSessionWhoseLogCannotBeReadAgainEndsItsSubscribers: a
// session whose step the ledger refused stops its run, and once its log
// cannot be read again, its subscriber ends with the ledger's error.
func TestEngine_aSessionWhoseLogCannotBeReadAgainEndsItsSubscribers(t *testing.T) {
	t.Parallel()
	// Arrange
	errRows := errors.New("rows")
	var failing atomic.Bool
	L := memory.New()
	L.Fault = func(method string, _ session.ID, writes []ledger.Write) error {
		switch {
		case !failing.Load():
			return nil
		case method == "State":
			return errRows
		case slices.ContainsFunc(writes, func(w ledger.Write) bool {
			return slices.ContainsFunc(w.Entries, func(e ledger.Entry) bool { return e.Kind == "step" })
		}):
			return errRefused
		}
		return nil
	}
	e, _ := hostedWith(t, engine.Config{Ledger: L}, openaitest.ScriptedURL(t, nil), registrytest.Manifest(), registrytest.Tools{})
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	failing.Store(true)

	// Act
	if err := e.Prompt(t.Context(), id, "", session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	for range sub.Events() {
	}

	// Assert
	if !errors.Is(sub.Err(), errRows) {
		t.Fatalf("the subscriber ended with %v; want the ledger's error %v", sub.Err(), errRows)
	}
}
