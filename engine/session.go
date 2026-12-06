package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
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

// sess is one session this process owns, as it read it from the ledger:
// every append to its log goes through it, under mu, so its one writer is
// this process and the log's order is the order of the appends. Its
// goroutine (loop) runs while it has work; the session leaves memory once
// its run suspends and no subscriber or job keeps it, and the next wake
// reads it again.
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
	// stepCancel stops the step that runs, when it can be cancelled: a
	// cancel the session is delivered, or its run stopping.
	stepCancel context.CancelCauseFunc
	// subs are the session's subscribers.
	subs map[*subscriber]struct{}
	// recent are the latest event entries; every event from recentFrom on
	// is among them. Followers read it without s.mu, so its entries are
	// only appended to and dropped from the front, never moved.
	recent     []ledger.Entry
	recentFrom session.Seq
	// running says the session's goroutine runs.
	running bool
	// state is the session's state. Its run changes it under mu, and reads
	// it without; deliver reads it under mu.
	state *sessionState
	// span is the context of the span of the session's running turn
	// (rowSpan).
	span telemetry.Carrier
	// st is the session's State, and saved the State as of its last step
	// entry; only its run, or a load, touches them. pending are the calls
	// of the Tools step it waits on that ran before its last run stopped,
	// by id, which its next run takes. records are the records of the side
	// effects of the open round's calls and of the calls with running
	// jobs, by scope and key, under mu.
	st, saved tacklr.State
	pending   map[string]tacklr.Call
	records   map[effectScope]map[string]tacklr.Effect
	// jobs stop the jobs of the session that run in this process, by id.
	jobs map[session.ID]context.CancelFunc
	// h is the session's harness, and mcp the MCP servers it connected.
	// Its run builds and uses it, again when the session's servers
	// change; it closes when the session leaves memory.
	h   *tacklr.Harness
	mcp []session.MCPServer
}

// errStopped is a run that stopped because the engine shut down.
var errStopped = errors.New("engine: shut down")

// load reads the session from the ledger as of its tail: its state, its
// running turn's span, its State, the calls of the Tools step it waits on
// that ran, the side effects it keeps and its mailbox. Call it with s.mu
// held. It fails with session.ErrNotFound, and for a log the engine did
// not write.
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
	var span telemetry.Carrier
	var own []session.Row
	pending := map[string]tacklr.Call{}
	records := map[effectScope]map[string]tacklr.Effect{}
	for _, row := range rows {
		what := "row " + row.Kind + " " + row.Key
		switch row.Kind {
		case rowEngine:
			err = decode(s.id, what, row.Value, &state)
		case rowSpan:
			err = decode(s.id, what, row.Value, &span)
		case rowCall:
			var c tacklr.Call
			err = decode(s.id, what, row.Value, &c)
			pending[row.Key] = c
		case rowEffect:
			var e callEffect
			err = decode(s.id, what, row.Value, &e)
			keepEffect(records, e.effectScope, e.Effect)
		default:
			own = append(own, row)
		}
		if err != nil {
			return err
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
		if err := decode(s.id, fmt.Sprintf("entry %d", en.Seq), en.Value, &mail[i].Wake); err != nil {
			return err
		}
	}
	s.rec, s.tail, s.recent, s.recentFrom = rec, rec.Tail, nil, rec.Tail+1
	s.state, s.span, s.st, s.saved, s.pending, s.records, s.mail = state, span, st, st, pending, records, mail
	return nil
}

// keepEffect keeps rec, a record of sc, in records: the last of its key.
func keepEffect(records map[effectScope]map[string]tacklr.Effect, sc effectScope, rec tacklr.Effect) {
	if records[sc] == nil {
		records[sc] = map[string]tacklr.Effect{}
	}
	records[sc][rec.Key] = rec
}

// closed reports whether the session was delivered a close: clients no
// longer find it. Call it with s.mu held.
func (s *sess) closed() bool {
	isClose := func(w wake) bool { return w.Kind == wakeClose }
	return s.state.Phase == phaseClosed || slices.ContainsFunc(s.state.Held, isClose) || slices.ContainsFunc(s.mail, func(q queued) bool { return isClose(q.Wake) })
}

// busy reports whether the session has work: wakes, brain writes, a
// step that is not a wait for a wake, or a job that runs in no goroutine
// and waits for nothing (lost). Call it with s.mu held.
func (s *sess) busy() bool {
	return len(s.mail) > 0 || len(s.state.Writes) > 0 || s.state.Next.Kind != reqTake || !s.state.Next.Block || len(s.lost()) > 0
}

// evict forgets s once nothing keeps it in memory: no run, subscriber or
// job. Its harness closes, and the next operation on the session reads it
// again (Engine.own). Call it with s.mu held.
func (s *sess) evict() {
	if s.running || len(s.subs) > 0 || len(s.jobs) > 0 {
		return
	}
	s.closeHarness()
	s.owned = false
	s.e.drop(s)
}

// append writes w, the session's own entries, after the log's tail, and
// others to other sessions, in one write, in the trace of ctx; only the
// engine's shutdown stops it. It returns the tails of others. Call it
// with s.mu held, and with the mu of each session others add to
// (Engine.lock).
func (s *sess) append(ctx context.Context, w ledger.Write, others ...ledger.Write) ([]session.Seq, error) {
	if err := s.e.ctx.Err(); err != nil {
		return nil, errStopped
	}
	w.ID = s.id
	writes := append([]ledger.Write{w}, others...)
	now := time.Now()
	for _, w := range writes {
		for i := range w.Entries {
			w.Entries[i].At = now
		}
	}
	tails, err := s.e.cfg.Ledger.Append(trace.ContextWithSpan(s.e.ctx, trace.SpanFromContext(ctx)), writes...)
	if err != nil {
		return nil, err
	}
	tail := tails[0]
	first := tail - session.Seq(len(w.Entries)) + 1
	logged := false
	for i, en := range w.Entries {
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
	return tails[1:], nil
}

// commit appends w, the session's step, in one write with the sessions it
// creates and the wakes it sends others (sends, by session), and puts each
// wake in the mailbox of its session when this process has it in memory.
// It returns the sessions to start once s.mu is released: the ones it
// created, and the ones it woke that are not in memory. Call it with s.mu
// held; it unlocks it to lock the sessions it wakes (Engine.lock), and
// holds it again when it returns.
func (s *sess) commit(ctx context.Context, w ledger.Write, creates []ledger.Write, sends map[session.ID][]wake) ([]session.ID, error) {
	targets := s.e.lock(s, slices.Sorted(maps.Keys(sends)))
	writes := creates
	for _, t := range targets {
		tw := ledger.Write{ID: t.id}
		for _, wk := range sends[t.id] {
			tw.Entries = append(tw.Entries, wakeEntry(wk))
		}
		writes = append(writes, tw)
	}
	tails, err := s.append(ctx, w, writes...)
	var start []session.ID
	for i, t := range targets {
		switch wakes := sends[t.id]; {
		case err == nil && t.owned:
			t.tail = tails[len(creates)+i]
			seq := t.tail - session.Seq(len(wakes))
			for _, wk := range wakes {
				seq++
				t.queue(seq, wk)
			}
		case err == nil:
			start = append(start, t.id)
		}
		t.mu.Unlock()
	}
	if err != nil {
		return nil, err
	}
	for _, c := range creates {
		start = append(start, c.ID)
	}
	return start, nil
}

// deliver logs w in the session's mailbox, in the trace of ctx, and
// queues it. A wake to a session that ended is not found, except a close;
// a session closes once it is delivered a close, and takes no wake after
// it. A resume's answer must answer an ask the session's turn waits on
// (tacklr.Round.Asked): it fails with tacklr.ErrInvalid. Call it with s.mu
// held.
func (s *sess) deliver(ctx context.Context, w wake) error {
	switch {
	case s.closed():
		return nil
	case s.state.Ended && w.Kind != wakeClose:
		return fmt.Errorf("%w: session %s ended", session.ErrNotFound, s.id)
	case w.Kind == wakeResume && w.Resume.CallID != "":
		if _, err := s.state.Round.Asked(w.Resume.CallID, w.Resume.Answer); err != nil {
			return err
		}
	}
	if _, err := s.append(ctx, ledger.Write{Entries: []ledger.Entry{wakeEntry(w)}}); err != nil {
		return err
	}
	s.queue(s.tail, w)
	return nil
}

// queue puts w, logged at seq, in the session's mailbox and starts the
// session when it does not run; a cancel stops the step that runs. Call
// it with s.mu held.
func (s *sess) queue(seq session.Seq, w wake) {
	s.mail = append(s.mail, queued{Seq: seq, Wake: w})
	if w.Kind == wakeCancel && s.stepCancel != nil {
		s.stepCancel(nil)
	}
	s.startLocked()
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

// loop runs the session until it suspends. A run the ledger or a brain
// write stopped runs again (retry), from the session read from the ledger
// again; one the engine's shutdown stopped, or one whose session is gone
// or no longer reads, stops for good and forgets the session.
func (s *sess) loop() {
	ctx, forget := context.WithCancel(s.e.ctx)
	defer forget()
	runs := 0
	err := retry(ctx, s.e.backoff(), func() error {
		if runs++; runs > 1 {
			s.mu.Lock()
			err := s.load(ctx)
			s.mu.Unlock()
			if err != nil {
				slog.Error("session reload failed", "area", telemetry.AreaRuntime, "session", s.id, "error", err)
				forget()
				return err
			}
		}
		err := s.runOnce()
		if err != nil {
			slog.Error("session run stopped", "area", telemetry.AreaRuntime, "session", s.id, "error", err)
		}
		return err
	})
	if err == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopJobs()
	s.closeHarness()
	s.owned = false
	s.e.drop(s)
}

// runOnce is one run of the session, from its state, until it suspends
// (run.steps); it returns why it stopped before.
func (s *sess) runOnce() error {
	s.mu.Lock()
	r := &run{e: s.e, s: s, done: s.pending}
	s.pending = map[string]tacklr.Call{}
	s.mu.Unlock()
	return r.steps()
}

// retry runs attempt until it succeeds or ctx ends: after a failure it
// waits backoff, twice as long after each further one, up to 30 seconds.
// It returns ctx's error once ctx ends.
func retry(ctx context.Context, backoff time.Duration, attempt func() error) error {
	for {
		if err := attempt(); err == nil || ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 30*time.Second)
	}
}
