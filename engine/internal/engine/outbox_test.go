package engine_test

import (
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus/bustest"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/engine/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// completes holds once the bus has n complete events.
func completes(n int) func([]session.Published) bool {
	return func(ps []session.Published) bool {
		return len(slices.DeleteFunc(slices.Clone(ps), func(p session.Published) bool {
			return p.Event == nil || p.Event.Type != session.EventComplete
		})) >= n
	}
}

// seqs are the seqs of the events of session id among ps, in order.
func seqs(ps []session.Published, id session.ID) []session.Seq {
	var out []session.Seq
	for _, p := range ps {
		if p.Session == id {
			out = append(out, p.Seq)
		}
	}
	return out
}

// loggedSeqs are the seqs of the events session id's log has.
func loggedSeqs(t *testing.T, e *engine.Engine, id session.ID) []session.Seq {
	t.Helper()
	var out []session.Seq
	for after := session.Seq(0); ; {
		page, err := e.Events(t.Context(), id, after, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range page.Events {
			out = append(out, ev.Seq)
		}
		if !page.More {
			return out
		}
		after = page.Through
	}
}

// hello is a model that answers "hello" to every prompt.
func hello(t *testing.T) string {
	t.Helper()
	return openaitest.ScriptedURL(t, func([]*message.Message) openaitest.Chunk { return openaitest.Text("hel", "lo") })
}

// TestOutbox_aBusThatFailsIsPublishedToAgainOnceItTakesThem: the events a
// failing bus refused, or of a batch it took only the first of, arrive
// once it takes them, from the first it did not take: each once, in
// order.
func TestOutbox_aBusThatFailsIsPublishedToAgainOnceItTakesThem(t *testing.T) {
	t.Parallel()
	// Arrange
	b := bustest.New()
	b.Fails, b.Hold = 3, make(chan struct{})
	e, _ := hostedWith(t, engine.Config{Bus: b}, hello(t), registrytest.Manifest(), registrytest.Tools{})
	id := create(t, e, session.Create{})
	turn(t, e, id, func() error { return e.Prompt(t.Context(), id, "", session.Prompt{Text: "hi"}) })

	// Act
	close(b.Hold)
	_, got := b.Until(t, completes(1))

	// Assert
	if want := loggedSeqs(t, e, id); !slices.Equal(seqs(got, id), want) {
		t.Fatalf("the bus has seqs %v, want the log's %v", seqs(got, id), want)
	}
}

// TestOutbox_aRestartedEnginePublishesFromWhereTheLedgerSaysTheBusHasEvents:
// events logged while the bus was down are published by the engine that
// recovers the session, from the seq the ledger records the bus has the
// earlier ones through, so the two buses have the log's events once.
func TestOutbox_aRestartedEnginePublishesFromWhereTheLedgerSaysTheBusHasEvents(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	first := bustest.New()
	before, _ := hostedWith(t, engine.Config{Ledger: L, Bus: first}, hello(t), registrytest.Manifest(), registrytest.Tools{})
	id := create(t, before, session.Create{})
	if err := before.Prompt(t.Context(), id, "", session.Prompt{Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	_, published := first.Until(t, completes(1))
	first.Down()
	prompt(t, before, id, "again")
	if err := before.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	second := bustest.New()
	after, _ := hostedWith(t, engine.Config{Ledger: L, Bus: second}, hello(t), registrytest.Manifest(), registrytest.Tools{})

	// Act
	err := after.Recover(t.Context())
	_, republished := second.Until(t, completes(1))

	// Assert
	all := append(seqs(published, id), seqs(republished, id)...)
	if want := loggedSeqs(t, after, id); err != nil || !slices.Equal(all, want) {
		t.Fatalf("recover %v; the buses have seqs %v then %v, want the log's %v once", err, seqs(published, id), seqs(republished, id), want)
	}
}

// TestEngine_aRecoverGoesOnPastASessionTheLedgerCannotRead: a session
// whose read fails in the ledger is left for its next wake, and a recover
// takes back the others, publishing the events the bus did not take; a
// delete of it fails with the ledger's error.
func TestEngine_aRecoverGoesOnPastASessionTheLedgerCannotRead(t *testing.T) {
	t.Parallel()
	// Arrange
	var unreadable atomic.Bool
	L := memory.New()
	L.Fault = func(_ string, id session.ID, _ []ledger.Write) error {
		if unreadable.Load() && id == "unreadable" {
			return errRefused
		}
		return nil
	}
	down := bustest.New()
	down.Down()
	before, _ := hostedWith(t, engine.Config{Ledger: L, Bus: down}, hello(t), registrytest.Manifest(), registrytest.Tools{})
	create(t, before, session.Create{ID: "unreadable"})
	id := create(t, before, session.Create{})
	prompt(t, before, id, "hi")
	if err := before.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	unreadable.Store(true)
	b := bustest.New()
	after, _ := hostedWith(t, engine.Config{Ledger: L, Bus: b}, hello(t), registrytest.Manifest(), registrytest.Tools{})

	// Act
	err := after.Recover(t.Context())
	_, published := b.Until(t, completes(1))
	deleteErr := after.Delete(t.Context(), "unreadable")

	// Assert
	if want := loggedSeqs(t, after, id); err != nil || !slices.Equal(seqs(published, id), want) || !errors.Is(deleteErr, errRefused) {
		t.Fatalf("recover %v; the bus has seqs %v, want the log's %v; delete %v, want the ledger's error", err, seqs(published, id), want, deleteErr)
	}
}

// TestOutbox_theEventsOfATreeDeletedWhileTheyPublishArrive: the events a
// publish holds as their tree is deleted reach the bus, and its publisher
// ends.
func TestOutbox_theEventsOfATreeDeletedWhileTheyPublishArrive(t *testing.T) {
	t.Parallel()
	// Arrange
	b := bustest.New()
	b.Hold = make(chan struct{})
	e, _ := hostedWith(t, engine.Config{Bus: b}, hello(t), registrytest.Manifest(), registrytest.Tools{})
	id := create(t, e, session.Create{})
	ctx := t.Context()
	prompt(t, e, id, "hi")
	if err := e.Close(ctx, id); err != nil {
		t.Fatal(err)
	}

	// Act
	err := e.Delete(ctx, id)
	close(b.Hold)
	_, got := b.Until(t, func(ps []session.Published) bool { return len(ps) > 0 })

	// Assert
	if err != nil || got[0].Session != id || got[0].Seq == 0 {
		t.Fatalf("delete %v; the bus has %+v, want the deleted session's events", err, got)
	}
}

// TestOutbox_aLedgerThatCannotRecordWhatTheBusHasHasItsEventsPublishedAgain:
// while the ledger refuses to record how far the bus has a session's
// events, they are published again, so the bus has the log's events,
// deduped by seq; a recover the ledger cannot list the sessions behind
// for fails with its error.
func TestOutbox_aLedgerThatCannotRecordWhatTheBusHasHasItsEventsPublishedAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	var failing atomic.Value
	failing.Store("Publish")
	L := memory.New()
	L.Fault = func(method string, _ session.ID, _ []ledger.Write) error {
		if failing.Load() == method {
			return errRefused
		}
		return nil
	}
	b := bustest.New()
	e, _ := hostedWith(t, engine.Config{Ledger: L, Bus: b}, hello(t), registrytest.Manifest(), registrytest.Tools{})
	id := create(t, e, session.Create{})

	// Act
	err := e.Prompt(t.Context(), id, "", session.Prompt{Text: "hi"})
	_, got := b.Until(t, completes(2))
	failing.Store("")
	want := loggedSeqs(t, e, id)
	failing.Store("Unpublished")
	recoverErr := e.Recover(t.Context())

	// Assert
	if err != nil || !errors.Is(recoverErr, errRefused) {
		t.Fatalf("prompt %v, recover %v; want the recover to fail with the ledger's error", err, recoverErr)
	}
	if deduped := slices.Compact(slices.Sorted(slices.Values(seqs(got, id)))); !slices.Equal(deduped, want) {
		t.Fatalf("the bus has seqs %v; want the log's %v, deduped", seqs(got, id), want)
	}
}
