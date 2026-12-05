package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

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
	tok   ledger.Token
	tail  session.Seq
	// mail are the wakes in the log that no step took yet, in order.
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
	// running says the session's goroutine runs. state and steps are what
	// its next run starts from: the State, and the steps to replay. The run
	// takes them, so state is nil while it runs.
	running bool
	state   *sessionState
	steps   []step
	partial map[int]tacklr.Call
	// ended says the session ended: it takes no wake but a close. closed
	// says a close was delivered: clients no longer find it.
	ended  bool
	closed bool
}

var (
	// errStopped is a run that stopped because the engine shut down.
	errStopped = errors.New("engine: shut down")
	// errDiverged is a replay that asked for a step the log does not have
	// next: the session no longer runs as it ran.
	errDiverged = errors.New("engine: the session does not replay its log")
)

// load reads the session from the ledger: its mailbox, how it ended, or the
// State and steps its next run starts from. Call it with s.mu held.
func (s *sess) load(ctx context.Context) error {
	L := s.e.cfg.Ledger
	rec, err := L.Session(ctx, s.id)
	if err != nil {
		return err
	}
	entries, err := L.From(ctx, s.id, kindSuspend)
	if err != nil {
		return err
	}
	if len(entries) == 0 || entries[0].Kind != kindSuspend {
		return fmt.Errorf("%w: session %s has no state", session.ErrNotFound, s.id)
	}
	var sus suspended
	if err := json.Unmarshal(entries[0].Value, &sus); err != nil {
		return fmt.Errorf("session %s entry %d: %w", s.id, entries[0].Seq, err)
	}
	mail, taken, ended := sus.Mail, map[session.Seq]bool{}, sus.State.Ended
	var steps []step
	var calls map[int]tacklr.Call
	for _, en := range entries[1:] {
		switch en.Kind {
		case kindEvent:
		case kindWake:
			var w Wake
			err = json.Unmarshal(en.Value, &w)
			mail = append(mail, queued{Seq: en.Seq, Wake: w})
		case kindCall:
			var rec record
			var c tacklr.Call
			if err = json.Unmarshal(en.Value, &rec); err == nil {
				err = json.Unmarshal(rec.Value, &c)
			}
			c.Err = rec.Err.err()
			if calls == nil {
				calls = map[int]tacklr.Call{}
			}
			calls[rec.Index] = c
		default:
			ended = ended || en.Kind == kindEnd
			st := step{kind: en.Kind}
			err = json.Unmarshal(en.Value, &st.rec)
			for _, n := range st.rec.Taken {
				taken[n] = true
			}
			if en.Kind == kindTools {
				st.calls, calls = calls, nil
			}
			steps = append(steps, st)
		}
		if err != nil {
			return fmt.Errorf("session %s entry %d: %w", s.id, en.Seq, err)
		}
	}
	closeWake := slices.ContainsFunc(mail, func(q queued) bool { return q.Wake.Kind == WakeClose })
	s.rec, s.tail, s.recent, s.recentFrom = rec, rec.Tail, nil, rec.Tail+1
	s.mail = slices.DeleteFunc(mail, func(q queued) bool { return taken[q.Seq] })
	s.state, s.steps, s.partial = sus.State, steps, calls
	s.ended, s.closed = ended, sus.State.Phase == phaseClosed || closeWake
	s.status, s.jobs = sus.State.status(), sus.State.jobs()
	return nil
}

// acquire makes this process the session's owner: from the owner the
// ledger records when it does not own it yet, else from its own token, so
// an owner that lost the session meanwhile is fenced off before it runs a
// step. Call it with s.mu held.
func (s *sess) acquire(ctx context.Context) error {
	expect := s.rec.Owner.Token
	if s.owned {
		expect = s.tok
	}
	tok, err := s.e.cfg.Ledger.Acquire(ctx, s.id, s.e.cfg.Addr, expect)
	if err != nil {
		return err
	}
	s.tok, s.owned = tok, true
	return nil
}

// append writes entries after the log's tail, and drops the wakes taken
// from the mailbox. Call it with s.mu held.
func (s *sess) append(entries []ledger.Entry, taken []session.Seq) error {
	if err := s.e.ctx.Err(); err != nil {
		return errStopped
	}
	now := time.Now()
	for i := range entries {
		entries[i].At = now
	}
	if err := s.e.cfg.Ledger.Append(s.e.ctx, s.id, s.tok, s.tail, entries); err != nil {
		return err
	}
	for i, en := range entries {
		if en.Kind == kindEvent {
			en.Seq = s.tail + session.Seq(i) + 1
			s.recent = append(s.recent, en)
		}
	}
	if drop := len(s.recent) - recentEvents; drop > 0 {
		s.recentFrom = s.recent[drop-1].Seq + 1
		s.recent = s.recent[drop:]
	}
	s.tail += session.Seq(len(entries))
	if len(taken) > 0 {
		s.mail = slices.DeleteFunc(s.mail, func(q queued) bool { return slices.Contains(taken, q.Seq) })
	}
	if slices.ContainsFunc(entries, func(en ledger.Entry) bool { return en.Kind == kindEvent }) {
		s.logged()
	}
	return nil
}

// deliver logs w in the session's mailbox and starts the session when it
// does not run; a cancel also stops the step that runs. A wake to a
// session that ended is not found, except a close; a session closes once
// it is delivered a close, and takes no wake after it.
func (s *sess) deliver(w Wake) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return nil
	case s.ended && w.Kind != WakeClose:
		return fmt.Errorf("%w: session %s ended", session.ErrNotFound, s.id)
	}
	seq := s.tail + 1
	if err := s.append([]ledger.Entry{{Kind: kindWake, Value: encode(w)}}, nil); err != nil {
		return err
	}
	s.mail = append(s.mail, queued{Seq: seq, Wake: w})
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

// loop runs the session until it suspends with an empty mailbox or ends.
// A run the ledger or the secret storage stopped starts again from the
// ledger after a backoff; one fenced off by another owner, one whose log
// does not replay, or one the engine's shutdown stopped, stops for good.
func (s *sess) loop() {
	for again, failures := true, 0; again; {
		var err error
		if again, err = s.runOnce(); err != nil {
			failures++
			again = s.restart(err, failures)
		}
	}
}

// restart is what follows the failures-th run in a row that stopped, with
// err: after a backoff, the session is read from the ledger again, and it
// reports whether the session can run again. A final err, a shutdown or a
// failed read forgets the session.
func (s *sess) restart(err error, failures int) bool {
	slog.Error("session run stopped", "area", telemetry.AreaRuntime, "session", s.id, "error", err)
	final := errors.Is(err, errStopped) || errors.Is(err, errDiverged) || errors.Is(err, ledger.ErrFenced)
	if !final {
		s.e.backoff(s.e.ctx, failures)
	}
	if !final && s.e.ctx.Err() == nil {
		s.mu.Lock()
		err = s.load(s.e.ctx)
		if err == nil {
			err = s.acquire(s.e.ctx)
		}
		s.mu.Unlock()
		if err == nil {
			return true
		}
		slog.Error("session reload failed", "area", telemetry.AreaRuntime, "session", s.id, "error", err)
	}
	s.e.drop(s)
	return false
}

// runOnce is one run of the session: it replays the steps it starts with,
// then runs live until the session suspends. Its turns run on a goroutine
// of its own, which a step that cannot go on ends (run.exit) with why.
// again says the session suspended with wakes in its mailbox, so it runs
// again at once.
func (s *sess) runOnce() (again bool, err error) {
	s.mu.Lock()
	r := &run{e: s.e, s: s, root: s.rec.Root, state: s.state, steps: s.steps, partial: s.partial}
	s.state, s.steps, s.partial = nil, nil, nil
	s.mu.Unlock()
	spec := tacklr.FindSpecialist(s.e.cfg.Agent.Specialists, r.state.Specialist)
	r.state.runs = spec != nil && spec.Run != nil
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer r.drop()
		r.turns()
	}()
	<-done
	return r.again, r.stopped
}
