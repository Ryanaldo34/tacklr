package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// eventBus is an event bus in memory: the messages it has, in the order
// it took them. It refuses the next fails publishes, taking the first
// message of one of several, and every publish while down; with hold, a
// publish waits until hold closes.
type eventBus struct {
	hold  chan struct{}
	mu    sync.Mutex
	msgs  []bus.Message
	fails int
	down  bool
	took  chan struct{}
}

func newBus() *eventBus { return &eventBus{took: make(chan struct{}, 1)} }

func (b *eventBus) Publish(_ context.Context, msgs []bus.Message) (int, error) {
	if b.hold != nil {
		<-b.hold
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	defer func() {
		select {
		case b.took <- struct{}{}:
		default:
		}
	}()
	if b.down {
		return 0, errors.New("bus: down")
	}
	if b.fails > 0 {
		b.fails--
		n := min(1, len(msgs)-1)
		b.msgs = append(b.msgs, msgs[:n]...)
		return n, errors.New("bus: unavailable")
	}
	b.msgs = append(b.msgs, msgs...)
	return len(msgs), nil
}

// setDown takes the bus down.
func (b *eventBus) setDown() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.down = true
}

// until waits until done holds for the bus's messages, and returns them
// with their bodies.
func (b *eventBus) until(t *testing.T, done func([]session.Published) bool) ([]bus.Message, []session.Published) {
	t.Helper()
	for {
		b.mu.Lock()
		msgs := slices.Clone(b.msgs)
		b.mu.Unlock()
		bodies := make([]session.Published, len(msgs))
		for i, m := range msgs {
			if err := json.Unmarshal(m.Body, &bodies[i]); err != nil {
				t.Fatal(err)
			}
		}
		if done(bodies) {
			return msgs, bodies
		}
		select {
		case <-b.took:
		case <-t.Context().Done():
			t.Fatalf("the bus has %+v", bodies)
		}
	}
}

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
	b := newBus()
	b.fails, b.hold = 3, make(chan struct{})
	e, _ := hostedWith(t, engine.Config{Bus: b}, hello(t), registrytest.Manifest(), registrytest.Tools{})
	id := create(t, e, session.Create{})
	turn(t, e, id, func() error { return e.Prompt(t.Context(), id, session.Prompt{Text: "hi"}) })

	// Act
	close(b.hold)
	_, got := b.until(t, completes(1))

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
	first := newBus()
	before, _ := hostedWith(t, engine.Config{Ledger: L, Bus: first}, hello(t), registrytest.Manifest(), registrytest.Tools{})
	id := create(t, before, session.Create{})
	if err := before.Prompt(t.Context(), id, session.Prompt{Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	_, published := first.until(t, completes(1))
	first.setDown()
	prompt(t, before, id, "again")
	if err := before.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	second := newBus()
	after, _ := hostedWith(t, engine.Config{Ledger: L, Bus: second}, hello(t), registrytest.Manifest(), registrytest.Tools{})

	// Act
	err := after.Recover(t.Context())
	_, republished := second.until(t, completes(1))

	// Assert
	all := append(seqs(published, id), seqs(republished, id)...)
	if want := loggedSeqs(t, after, id); err != nil || !slices.Equal(all, want) {
		t.Fatalf("recover %v; the buses have seqs %v then %v, want the log's %v once", err, seqs(published, id), seqs(republished, id), want)
	}
}

// TestEngine_aRecoverGoesOnPastASessionTheLedgerCannotRead: a session
// whose read fails in the ledger is left for its next wake, and a recover
// takes back the others, publishing the events the bus did not take.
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
	down := newBus()
	down.setDown()
	before, _ := hostedWith(t, engine.Config{Ledger: L, Bus: down}, hello(t), registrytest.Manifest(), registrytest.Tools{})
	create(t, before, session.Create{ID: "unreadable"})
	id := create(t, before, session.Create{})
	prompt(t, before, id, "hi")
	if err := before.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	unreadable.Store(true)
	b := newBus()
	after, _ := hostedWith(t, engine.Config{Ledger: L, Bus: b}, hello(t), registrytest.Manifest(), registrytest.Tools{})

	// Act
	err := after.Recover(t.Context())
	_, published := b.until(t, completes(1))

	// Assert
	if want := loggedSeqs(t, after, id); err != nil || !slices.Equal(seqs(published, id), want) {
		t.Fatalf("recover %v; the bus has seqs %v, want the log's %v", err, seqs(published, id), want)
	}
}

// TestOutbox_theEventsOfATreeDeletedWhileTheyPublishArrive: the events a
// publish holds as their tree is deleted reach the bus, and its publisher
// ends.
func TestOutbox_theEventsOfATreeDeletedWhileTheyPublishArrive(t *testing.T) {
	t.Parallel()
	// Arrange
	b := newBus()
	b.hold = make(chan struct{})
	e, _ := hostedWith(t, engine.Config{Bus: b}, hello(t), registrytest.Manifest(), registrytest.Tools{})
	id := create(t, e, session.Create{})
	ctx := t.Context()
	prompt(t, e, id, "hi")
	if err := e.Close(ctx, id); err != nil {
		t.Fatal(err)
	}

	// Act
	err := e.Delete(ctx, id)
	close(b.hold)
	_, got := b.until(t, func(ps []session.Published) bool { return len(ps) > 0 })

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
	b := newBus()
	e, _ := hostedWith(t, engine.Config{Ledger: L, Bus: b}, hello(t), registrytest.Manifest(), registrytest.Tools{})
	id := create(t, e, session.Create{})

	// Act
	err := e.Prompt(t.Context(), id, session.Prompt{Text: "hi"})
	_, got := b.until(t, completes(2))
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
