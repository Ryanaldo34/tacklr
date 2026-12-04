package engine

import (
	"encoding/json"
	"testing"

	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/session"
)

// TestSettle_whatItCannotLogStaysOwed: an ended session whose own log
// refuses the marker of what it did still owes it, so its next run does it
// again.
func TestSettle_whatItCannotLogStaysOwed(t *testing.T) {
	t.Parallel()
	// Arrange
	e, err := New(Config{Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc"})
	if err != nil {
		t.Fatal(err)
	}
	s := &sess{
		e: e, id: "job", appended: make(chan struct{}), closed: true,
		rec: ledger.Session{Identity: session.Identity{Parent: "gone", Task: true}},
		end: &ended{Job: &session.JobEnd{ID: "job"}},
	}

	// Act
	again, err := s.settle()

	// Assert
	if err == nil || again || s.delivered || s.cleaned || !s.owes() {
		t.Fatalf("settle %v, again %v, delivered %v, cleaned %v; want it failed and still owed", err, again, s.delivered, s.cleaned)
	}
}

// TestFinish_aCloseThatCameInAsTheSessionEndedClosesIt: a close in the
// mailbox that the session's run did not take before it ended closes the
// session with its end.
func TestFinish_aCloseThatCameInAsTheSessionEndedClosesIt(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	e, err := New(Config{Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := L.Create(ctx, ledger.Session{ID: "s", Root: "s", Owner: ledger.Owner{Addr: "proc"}}, nil); err != nil {
		t.Fatal(err)
	}
	s := &sess{e: e, id: "s", tok: 1, owned: true, appended: make(chan struct{}), mail: []queued{{Seq: 1, Wake: session.Wake{Kind: session.WakeClose}}}}

	// Act
	err = s.finish(newState("s", session.Identity{}, nil, nil), "", nil)
	last, lastErr := L.Last(ctx, "s", kindClosed)

	// Assert
	if err != nil || lastErr != nil || !s.closed || last.Seq != 2 {
		t.Fatalf("finish %v, closed %v, its entry at %d %v; want the session closed with its end", err, s.closed, last.Seq, lastErr)
	}
}

// TestSuspend_aWakeThatCameInAsTheSessionSuspendedRunsItAgain: a session
// that suspends with a wake its run did not take keeps the wake in its
// suspend entry, and runs again.
func TestSuspend_aWakeThatCameInAsTheSessionSuspendedRunsItAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	L := memory.New()
	e, err := New(Config{Ledger: L, Secrets: session.NewMemorySecretStorage(), Addr: "proc"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := L.Create(ctx, ledger.Session{ID: "s", Root: "s", Owner: ledger.Owner{Addr: "proc"}}, nil); err != nil {
		t.Fatal(err)
	}
	s := &sess{e: e, id: "s", tok: 1, owned: true, running: true, appended: make(chan struct{}), mail: []queued{{Seq: 1, Wake: session.Wake{Kind: session.WakePrompt}}}}

	// Act
	again, err := s.suspend(newState("s", session.Identity{}, nil, nil))
	last, lastErr := L.Last(ctx, "s", kindSuspend)
	var kept suspended
	if lastErr == nil {
		lastErr = json.Unmarshal(last.Value, &kept)
	}

	// Assert
	if err != nil || !again || !s.running || lastErr != nil || len(kept.Mail) != 1 {
		t.Fatalf("suspend %v, again %v, running %v, its entry %+v %v; want the wake kept and the session run again", err, again, s.running, kept, lastErr)
	}
}

// TestDeliver_aCloseToAnEndedSessionItCannotLogFails: a close to a session
// that ended, whose log refuses the close, fails and leaves it unclosed.
func TestDeliver_aCloseToAnEndedSessionItCannotLogFails(t *testing.T) {
	t.Parallel()
	// Arrange
	e, err := New(Config{Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "proc"})
	if err != nil {
		t.Fatal(err)
	}
	s := &sess{e: e, id: "gone", appended: make(chan struct{}), end: &ended{}}

	// Act
	err = s.deliver(session.Wake{Kind: session.WakeClose})

	// Assert
	if err == nil || s.closed {
		t.Fatalf("deliver %v, closed %v; want it failed and not closed", err, s.closed)
	}
}
