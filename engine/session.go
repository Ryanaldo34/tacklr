package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// recentEvents is how many of a session's latest events an owner keeps in
// memory, for subscribers that keep up; one further behind reads the log.
const recentEvents = 256

// sess is one session as this process read it from the ledger. A session
// this process owns is kept in the engine: every append to its log goes
// through it, under mu, so its one writer is this process and the log's
// order is the order of the appends. Its goroutine (loop) runs while it
// has work and stops when it suspends; a wake starts it again.
type sess struct {
	e  *Engine
	id session.ID

	mu    sync.Mutex
	owned bool
	rec   ledger.Session
	tail  session.Seq
	// mail are the wakes in the log after the state's TakenThrough, in
	// order.
	mail []queued
	// stepCancel stops the step that runs, when it can be cancelled.
	stepCancel context.CancelFunc
	// subs are the session's subscribers.
	subs map[*subscriber]struct{}
	// recent are the latest event entries; every event from recentFrom on
	// is among them. Followers read it without s.mu, so its entries are
	// only appended to and dropped from the front, never moved.
	recent     []ledger.Entry
	recentFrom session.Seq
	// status and jobs are the session's status and running jobs as of its
	// last entry.
	status Status
	jobs   []tacklr.Job
	// running says the session's goroutine runs. state, st and ran are
	// what its next run starts from: its state, its State and the calls of
	// the Tools step it waits on that ended. The run takes them.
	running bool
	state   *sessionState
	st      tacklr.State
	ran     map[int]tacklr.Call
	// ended says the session ended: it takes no wake but a close. closed
	// says a close was delivered: clients no longer find it.
	ended  bool
	closed bool
	// h is the session's harness, built for the MCP servers key hashes.
	// The run that runs uses it; it closes when the session closes or
	// leaves memory.
	h   *tacklr.Harness
	key [sha256.Size]byte
}

// errStopped is a run that stopped because the engine shut down.
var errStopped = errors.New("engine: shut down")

// load reads the session from the ledger as of its tail: its state, its
// State, the calls of the Tools step it waits on that ended, and its
// mailbox. Call it with s.mu held.
func (s *sess) load(ctx context.Context) error {
	L := s.e.cfg.Ledger
	rec, err := L.Session(ctx, s.id)
	if err != nil {
		return err
	}
	rows, err := L.State(ctx, s.id, rec.Tail)
	if err != nil {
		return err
	}
	var state *sessionState
	var own []ledger.Row
	ran := map[int]tacklr.Call{}
	for _, row := range rows {
		switch row.Kind {
		case rowEngine:
			err = json.Unmarshal(row.Value, &state)
		case rowCall:
			var c tacklr.Call
			err = json.Unmarshal(row.Value, &c)
			i, _ := strconv.Atoi(row.Key)
			ran[i] = c
		default:
			own = append(own, row)
		}
		if err != nil {
			return fmt.Errorf("session %s row %s %s: %w", s.id, row.Kind, row.Key, err)
		}
	}
	if state == nil {
		return fmt.Errorf("%w: session %s has no state", session.ErrNotFound, s.id)
	}
	st, err := tacklr.LoadState(own)
	if err != nil {
		return fmt.Errorf("session %s: %w", s.id, err)
	}
	wakes, err := L.Read(ctx, s.id, state.TakenThrough+1, rec.Tail, kindWake)
	if err != nil {
		return err
	}
	mail := make([]queued, len(wakes))
	for i, en := range wakes {
		mail[i].Seq = en.Seq
		if err := json.Unmarshal(en.Value, &mail[i].Wake); err != nil {
			return fmt.Errorf("session %s entry %d: %w", s.id, en.Seq, err)
		}
	}
	isClose := func(w Wake) bool { return w.Kind == WakeClose }
	closing := slices.ContainsFunc(state.Held, isClose) || slices.ContainsFunc(mail, func(q queued) bool { return isClose(q.Wake) })
	s.rec, s.tail, s.recent, s.recentFrom = rec, rec.Tail, nil, rec.Tail+1
	s.state, s.st, s.ran, s.mail = state, st, ran, mail
	s.ended, s.closed = state.Ended, state.Phase == phaseClosed || closing
	s.status, s.jobs = state.status(), state.jobs()
	return nil
}

// busy reports whether the session has work: wakes, effects, or a step
// that is not a wait for a wake. Call it with s.mu held.
func (s *sess) busy() bool {
	return len(s.mail) > 0 || len(s.state.Pending) > 0 || s.state.Next.Kind != reqTake || !s.state.Next.Block
}

// append writes entries after the log's tail, in the trace of ctx; only
// the engine's shutdown stops it. Call it with s.mu held.
func (s *sess) append(ctx context.Context, entries []ledger.Entry) error {
	if err := s.e.ctx.Err(); err != nil {
		return errStopped
	}
	now := time.Now()
	for i := range entries {
		entries[i].At = now
	}
	tail, err := s.e.cfg.Ledger.Append(trace.ContextWithSpan(s.e.ctx, trace.SpanFromContext(ctx)), s.id, s.e.cfg.Addr, entries)
	if err != nil {
		return err
	}
	first := tail - session.Seq(len(entries)) + 1
	logged := false
	for i, en := range entries {
		if en.Kind == kindEvent {
			en.Seq, logged = first+session.Seq(i), true
			s.recent = append(s.recent, en)
		}
	}
	if drop := len(s.recent) - recentEvents; drop > 0 {
		s.recentFrom = s.recent[drop-1].Seq + 1
		s.recent = s.recent[drop:]
	}
	s.tail = tail
	if logged {
		s.logged()
	}
	return nil
}

// deliver logs w in the session's mailbox, in the trace of ctx, and starts the session when it
// does not run; a cancel also stops the step that runs. A wake to a
// session that ended is not found, except a close; a session closes once
// it is delivered a close, and takes no wake after it.
func (s *sess) deliver(ctx context.Context, w Wake) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return nil
	case s.ended && w.Kind != WakeClose:
		return fmt.Errorf("%w: session %s ended", session.ErrNotFound, s.id)
	}
	if err := s.append(ctx, []ledger.Entry{{Kind: kindWake, Value: encode(w)}}); err != nil {
		return err
	}
	s.mail = append(s.mail, queued{Seq: s.tail, Wake: w})
	s.closed = w.Kind == WakeClose
	if w.Kind == WakeCancel && s.stepCancel != nil {
		s.stepCancel()
	}
	s.startLocked()
	return nil
}

// startLocked starts the session's goroutine when it does not run. Call
// it with s.mu held.
func (s *sess) startLocked() {
	if s.running {
		return
	}
	s.running = true
	s.e.wg.Go(s.loop)
}

// closeHarness closes the session's harness. Call it with s.mu held, or
// on the session's goroutine.
func (s *sess) closeHarness() {
	if s.h != nil {
		s.h.Close()
		s.h = nil
	}
}

// loop runs the session until it suspends. A run the ledger, the secret
// storage or an effect stopped starts again from the ledger after a
// backoff; one the engine's shutdown stopped, or one whose session is
// gone or no longer reads, stops for good.
func (s *sess) loop() {
	for failures := 1; ; failures++ {
		err := s.runOnce()
		if err == nil || !s.restart(err, failures) {
			return
		}
	}
}

// restart is what follows the failures-th run in a row that stopped, with
// err: after a backoff, the session is read from the ledger again, and it
// reports whether the session runs again. A shutdown or a failed read
// forgets the session.
func (s *sess) restart(err error, failures int) bool {
	slog.Error("session run stopped", "area", telemetry.AreaRuntime, "session", s.id, "error", err)
	if !errors.Is(err, errStopped) && s.e.backoff(s.e.ctx, failures) {
		s.mu.Lock()
		err = s.load(s.e.ctx)
		s.mu.Unlock()
		if err == nil {
			return true
		}
		slog.Error("session reload failed", "area", telemetry.AreaRuntime, "session", s.id, "error", err)
	}
	s.e.drop(s)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeHarness()
	return false
}

// runOnce is one run of the session, from the state it read last, until
// it suspends. Its steps run on a goroutine of their own, which a step
// that cannot go on ends (run.exit) with why.
func (s *sess) runOnce() error {
	s.mu.Lock()
	r := &run{e: s.e, s: s, state: s.state, st: s.st, ran: s.ran}
	s.state, s.ran = nil, nil
	s.mu.Unlock()
	spec := tacklr.FindSpecialist(s.e.cfg.Agent.Specialists, r.state.Specialist)
	r.state.runs = spec != nil && spec.Run != nil
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.steps()
	}()
	<-done
	return r.stopped
}
