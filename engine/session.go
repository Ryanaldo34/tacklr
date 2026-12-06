package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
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
	// stepCancel stops the step that runs, when it can be cancelled: a
	// cancel the session is delivered, or its run stopping.
	stepCancel context.CancelFunc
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
	// it without; readers read it under mu.
	state *sessionState
	// st is the session's State, and saved the State as of its last step
	// entry; ran are the calls of the Tools step it waits on that ended,
	// by index, and records the records of the side effects of the open
	// round's calls and of the calls with running jobs, by scope and key,
	// under mu. Only its run, or a load, touches st and saved.
	st, saved tacklr.State
	ran       map[int]ran
	records   map[effectScope]map[string]tacklr.Effect
	// jobs stop the jobs of the session that run in this process, by id.
	jobs map[session.ID]context.CancelFunc
	// secrets are the session's credentials, which the last request that
	// brought some left; stale says it brought MCP servers, so the harness
	// is built again before its next step.
	secrets session.Secrets
	stale   bool
	// h is the session's harness. Its run builds and uses it; it closes
	// when the session closes or leaves memory.
	h *tacklr.Harness
}

// errStopped is a run that stopped because the engine shut down.
var errStopped = errors.New("engine: shut down")

// load reads the session from the ledger as of its tail: its state, its
// State, the calls of the Tools step it waits on that ended, the side
// effects it keeps, its secrets and its mailbox. Call it with s.mu held.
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
	var own []session.Row
	done := map[int]ran{}
	records := map[effectScope]map[string]tacklr.Effect{}
	for _, row := range rows {
		switch row.Kind {
		case rowEngine:
			err = json.Unmarshal(row.Value, &state)
		case rowCall:
			var c ran
			err = json.Unmarshal(row.Value, &c)
			i, _ := strconv.Atoi(row.Key)
			done[i] = c
		case rowEffect:
			var e callEffect
			err = json.Unmarshal(row.Value, &e)
			keepEffect(records, e.effectScope, e.Effect)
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
	secrets, err := session.OpenSecrets(ctx, s.e.cfg.Sealer, s.id, rec.Secrets)
	if err != nil {
		return err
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
	s.rec, s.tail, s.recent, s.recentFrom = rec, rec.Tail, nil, rec.Tail+1
	s.state, s.st, s.saved, s.ran, s.records, s.mail, s.secrets = state, st, st, done, records, mail, secrets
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
	isClose := func(w Wake) bool { return w.Kind == WakeClose }
	return s.state.Phase == phaseClosed || slices.ContainsFunc(s.state.Held, isClose) || slices.ContainsFunc(s.mail, func(q queued) bool { return isClose(q.Wake) })
}

// busy reports whether the session has work: wakes, brain writes, a
// step that is not a wait for a wake, or a job that runs in no goroutine
// (lost). Call it with s.mu held.
func (s *sess) busy() bool {
	return len(s.mail) > 0 || len(s.state.Pending) > 0 || s.state.Next.Kind != reqTake || !s.state.Next.Block || len(s.lost()) > 0
}

// append writes entries after the log's tail, and others to other
// sessions, in one write, in the trace of ctx; only the engine's shutdown
// stops it. It returns the tails of others. Call it with s.mu held, and
// with the mu of each session others add to (Engine.lock).
func (s *sess) append(ctx context.Context, entries []ledger.Entry, others ...ledger.Write) ([]session.Seq, error) {
	if err := s.e.ctx.Err(); err != nil {
		return nil, errStopped
	}
	writes := append([]ledger.Write{{Session: ledger.Session{ID: s.id}, Entries: entries}}, others...)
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
	return tails[1:], nil
}

// commit appends entries, the session's step, in one write with the
// sessions it creates and the wakes it sends others (sends, by session),
// and puts each wake in the mailbox of its session when this process has
// it in memory. It returns the sessions to start once s.mu is released:
// the ones it created, and the ones it woke that are not in memory. Call it with s.mu held; it unlocks it to lock the sessions it
// wakes (Engine.lock), and holds it again when it returns.
func (s *sess) commit(ctx context.Context, entries []ledger.Entry, creates []ledger.Write, sends map[session.ID][]Wake) ([]session.ID, error) {
	targets := s.e.lock(s, slices.Sorted(maps.Keys(sends)))
	writes := creates
	for _, t := range targets {
		w := ledger.Write{Session: ledger.Session{ID: t.id}}
		for _, wake := range sends[t.id] {
			w.Entries = append(w.Entries, wakeEntry(wake))
		}
		writes = append(writes, w)
	}
	tails, err := s.append(ctx, entries, writes...)
	var start []session.ID
	for i, t := range targets {
		switch wakes := sends[t.id]; {
		case err == nil && t.owned:
			t.tail = tails[len(creates)+i]
			seq := t.tail - session.Seq(len(wakes))
			for _, wake := range wakes {
				seq++
				t.queue(seq, wake)
			}
		case err == nil:
			start = append(start, t.id)
		}
		t.mu.Unlock()
	}
	if err != nil {
		return nil, err
	}
	for _, w := range creates {
		start = append(start, w.Session.ID)
	}
	return start, nil
}

// deliver logs w in the session's mailbox, in the trace of ctx, with the
// session's secrets updated by sec, sealed in the same append; a close
// clears them. It starts the session when it does not run; a cancel also
// stops the step that runs. A wake to a session that ended is not found,
// except a close; a session closes once it is delivered a close, and takes
// no wake after it. A resume's answer must answer an ask the session's
// turn waits on (tacklr.Round.Asked): it fails with tacklr.ErrInvalid. It
// fails with the Sealer's error too.
func (s *sess) deliver(ctx context.Context, w Wake, sec session.Secrets) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed():
		return nil
	case s.state.Ended && w.Kind != WakeClose:
		return fmt.Errorf("%w: session %s ended", session.ErrNotFound, s.id)
	case w.Kind == WakeResume && w.Resume.CallID != "":
		if _, err := s.state.Round.Asked(w.Resume.CallID, w.Resume.Answer); err != nil {
			return err
		}
	}
	entry := wakeEntry(w)
	secrets := s.secrets.With(sec)
	if w.Kind != WakeClose && (len(sec.Auth.Bindings) > 0 || sec.MCP != nil) {
		sealed, err := secrets.Seal(ctx, s.e.cfg.Sealer, s.id)
		if err != nil {
			return err
		}
		entry.Secrets = sealed
	}
	if _, err := s.append(ctx, []ledger.Entry{entry}); err != nil {
		return err
	}
	s.secrets, s.stale = secrets, s.stale || sec.MCP != nil
	s.queue(s.tail, w)
	return nil
}

// queue puts w, logged at seq, in the session's mailbox and starts the
// session when it does not run: a close clears its credentials, and a
// cancel stops the step that runs. Call it with s.mu held.
func (s *sess) queue(seq session.Seq, w Wake) {
	s.mail = append(s.mail, queued{Seq: seq, Wake: w})
	switch {
	case w.Kind == WakeClose:
		s.secrets = session.Secrets{}
	case w.Kind == WakeCancel && s.stepCancel != nil:
		s.stepCancel()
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

// loop runs the session until it suspends. A run the ledger, the secret
// storage or a brain write stopped starts again (Engine.reload) after a
// backoff, from the session read from the ledger again; one the engine's
// shutdown stopped, or one whose session is gone or no longer reads,
// stops for good and forgets the session.
func (s *sess) loop() {
	ctx, forget := context.WithCancel(s.e.ctx)
	defer forget()
	runs := 0
	err := s.e.reload.Run(ctx, func(context.Context) error {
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
	s.e.drop(s)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopJobs()
	s.closeHarness()
}

// runOnce is one run of the session, from its state, until it suspends.
// Its steps run on a goroutine of their own, which a step that cannot go
// on ends (run.exit) with why.
func (s *sess) runOnce() error {
	r := &run{e: s.e, s: s}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.steps()
	}()
	<-done
	s.mu.Lock()
	defer s.mu.Unlock()
	return r.stopped
}
