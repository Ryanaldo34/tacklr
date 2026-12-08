package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/engine/bus"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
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

// TestOutbox_everyLoggedEventArrivesOnTheBusInItsSessionsOrderKeyedByItsRoot:
// the events of a tree's sessions each arrive once, in their log's order,
// with their session, root and seq, keyed by the root and named by their
// session and seq.
func TestOutbox_everyLoggedEventArrivesOnTheBusInItsSessionsOrderKeyedByItsRoot(t *testing.T) {
	t.Parallel()
	// Arrange
	b := newBus()
	e, _ := hostedWith(t, engine.Config{Bus: b}, hello(t), tacklr.AgentHost{})
	root := create(t, e, session.Create{ID: "root"})
	child := create(t, e, session.Create{ID: "child", Parent: root})

	// Act
	promptErr := errors.Join(e.Prompt(t.Context(), root, session.Prompt{Text: "hi"}), e.Prompt(t.Context(), child, session.Prompt{Text: "hi"}))
	msgs, got := b.until(t, completes(2))

	// Assert
	if promptErr != nil {
		t.Fatal(promptErr)
	}
	for _, id := range []session.ID{root, child} {
		if want := loggedSeqs(t, e, id); !slices.Equal(seqs(got, id), want) {
			t.Errorf("%s's events arrived at seqs %v; want its log's %v", id, seqs(got, id), want)
		}
	}
	for i, p := range got {
		if p.Root != root || p.Event == nil || p.Event.Seq != p.Seq || msgs[i].Key != bus.Token(string(root)) || msgs[i].ID != bus.Token(string(p.Session), strconv.Itoa(int(p.Seq))) {
			t.Fatalf("message %d is %+v keyed %s named %s; want the event of the tree of root, keyed by it and named by its session and seq", i, p, msgs[i].Key, msgs[i].ID)
		}
	}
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
	e, _ := hostedWith(t, engine.Config{Bus: b}, hello(t), tacklr.AgentHost{})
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
	before, _ := hostedWith(t, engine.Config{Ledger: L, Bus: first}, hello(t), tacklr.AgentHost{})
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
	after, _ := hostedWith(t, engine.Config{Ledger: L, Bus: second}, hello(t), tacklr.AgentHost{})

	// Act
	err := after.Recover(t.Context())
	_, republished := second.until(t, completes(1))

	// Assert
	all := append(seqs(published, id), seqs(republished, id)...)
	if want := loggedSeqs(t, after, id); err != nil || !slices.Equal(all, want) {
		t.Fatalf("recover %v; the buses have seqs %v then %v, want the log's %v once", err, seqs(published, id), seqs(republished, id), want)
	}
}

// TestOutbox_anEventTooLargeForTheBusArrivesWithoutItself: an event whose
// message would pass bus.MaxBody arrives as its seq, marked omitted.
func TestOutbox_anEventTooLargeForTheBusArrivesWithoutItself(t *testing.T) {
	t.Parallel()
	// Arrange
	b := newBus()
	long := strings.Repeat("x", bus.MaxBody)
	e, _ := hostedWith(t, engine.Config{Bus: b}, openaitest.ScriptedURL(t, func([]*message.Message) openaitest.Chunk { return openaitest.Text(long) }), tacklr.AgentHost{})
	id := create(t, e, session.Create{})

	// Act
	err := e.Prompt(t.Context(), id, session.Prompt{Text: "hi"})
	msgs, got := b.until(t, func(ps []session.Published) bool {
		return slices.ContainsFunc(ps, func(p session.Published) bool { return p.Omitted })
	})

	// Assert
	i := slices.IndexFunc(got, func(p session.Published) bool { return p.Omitted })
	if err != nil || got[i].Event != nil || got[i].Seq == 0 || len(msgs[i].Body) > bus.MaxBody {
		t.Fatalf("prompt %v; the long reply arrived as %+v in %d bytes; want its seq, omitted", err, got[i], len(msgs[i].Body))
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
	e, _ := hostedWith(t, engine.Config{Bus: b}, hello(t), tacklr.AgentHost{})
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
	L, pool, schema := pgLedger(t)
	b := newBus()
	e, _ := hostedWith(t, engine.Config{Ledger: L, Bus: b}, hello(t), tacklr.AgentHost{})
	id := create(t, e, session.Create{})
	exec(t, pool, "CREATE FUNCTION "+schema+".refuse_mark() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "+
		"IF NEW.published <> OLD.published THEN RAISE EXCEPTION 'refused'; END IF; RETURN NEW; END $$")
	exec(t, pool, "CREATE TRIGGER refused_mark BEFORE UPDATE ON "+schema+".ledger_sessions FOR EACH ROW EXECUTE FUNCTION "+schema+".refuse_mark()")

	// Act
	err := e.Prompt(t.Context(), id, session.Prompt{Text: "hi"})
	_, got := b.until(t, completes(2))
	exec(t, pool, "DROP TRIGGER refused_mark ON "+schema+".ledger_sessions")
	want := loggedSeqs(t, e, id)
	exec(t, pool, "DROP INDEX "+schema+".ledger_sessions_unpublished")
	exec(t, pool, "ALTER TABLE "+schema+".ledger_sessions ALTER COLUMN published TYPE text")
	recoverErr := e.Recover(t.Context())

	// Assert
	if err != nil || recoverErr == nil || !strings.Contains(recoverErr.Error(), "SQLSTATE") {
		t.Fatalf("prompt %v, recover %v; want the recover to fail with Postgres's error", err, recoverErr)
	}
	if deduped := slices.Compact(slices.Sorted(slices.Values(seqs(got, id)))); !slices.Equal(deduped, want) {
		t.Fatalf("the bus has seqs %v; want the log's %v, deduped", seqs(got, id), want)
	}
}
