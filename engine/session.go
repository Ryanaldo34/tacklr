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
	// appended closes, and is replaced, on each append: a subscriber waits
	// on it for the next events.
	appended chan struct{}
	// recent are the latest event entries; every event from recentFrom on
	// is among them. Followers read it without s.mu, so its entries are
	// only appended to and dropped from the front, never moved.
	recent     []ledger.Entry
	recentFrom session.Seq
	// status is the session's status as of its last entry.
	status session.Status
	// running says the session's goroutine runs. state and steps are what
	// its next run starts from: the State, and the steps to replay. The run
	// takes them, so state is nil while it runs.
	running bool
	state   *sessionState
	steps   []step
	partial map[int]recordedCall
	// end is how the session ended, once it did. What it owes once it ended
	// is done when its markers are logged: delivered, its parent has its
	// end; cleaned, its close's cleanup ran.
	end       *ended
	closed    bool
	delivered bool
	cleaned   bool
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
	mail, taken := sus.Mail, map[session.Seq]bool{}
	var steps []step
	var calls map[int]recordedCall
	var end *ended
	closed, delivered, cleaned := false, false, false
	for _, en := range entries[1:] {
		switch en.Kind {
		case kindEvent:
		case kindClosed:
			closed = true
		case kindDelivered:
			delivered = true
		case kindCleaned:
			cleaned = true
		case kindWake:
			var w session.Wake
			err = json.Unmarshal(en.Value, &w)
			mail = append(mail, queued{Seq: en.Seq, Wake: w})
		case kindCall:
			var c recordedCall
			err = json.Unmarshal(en.Value, &c)
			if calls == nil {
				calls = map[int]recordedCall{}
			}
			calls[c.Index] = c
		case kindEnd:
			end = &ended{}
			err = json.Unmarshal(en.Value, end)
		default:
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
	s.rec, s.tail, s.recent, s.recentFrom = rec, rec.Tail, nil, rec.Tail+1
	s.mail = slices.DeleteFunc(mail, func(q queued) bool { return taken[q.Seq] })
	s.state, s.steps, s.partial = sus.State, steps, calls
	s.end, s.closed, s.delivered, s.cleaned = end, closed, delivered, cleaned
	s.status = sus.State.status()
	if end != nil {
		s.status = end.Status
	}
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
	close(s.appended)
	s.appended = make(chan struct{})
	return nil
}

// deliver logs w in the session's mailbox and starts the session when it
// does not run; a cancel also stops the step that runs. A wake to a
// session that ended is not found, except a close, which closes it.
func (s *sess) deliver(w session.Wake) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.end != nil {
		switch {
		case w.Kind != session.WakeClose:
			return fmt.Errorf("%w: session %s ended", session.ErrNotFound, s.id)
		case s.closed:
			return nil
		}
		if err := s.append([]ledger.Entry{{Kind: kindClosed}}, nil); err != nil {
			return err
		}
		s.closed = true
		s.startLocked()
		return nil
	}
	seq := s.tail + 1
	if err := s.append([]ledger.Entry{{Kind: kindWake, Value: encode(w)}}, nil); err != nil {
		return err
	}
	s.mail = append(s.mail, queued{Seq: seq, Wake: w})
	if w.Kind == session.WakeCancel && s.stepCancel != nil {
		s.stepCancel()
	}
	s.startLocked()
	return nil
}

// owes reports whether the session ended and did not yet do all it owes:
// tell its parent how it ended, or clean up after its close. Call it with
// s.mu held.
func (s *sess) owes() bool {
	return s.end != nil && (s.end.Job != nil && !s.delivered || s.closed && !s.cleaned)
}

// startLocked starts the session's goroutine when it does not run and has
// work: a run, or what it owes. Call it with s.mu held.
func (s *sess) startLocked() {
	if s.running || s.end != nil && !s.owes() {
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
	delay := s.e.cfg.RetryBackoff
	for again := true; again; {
		var err error
		if again, err = s.runOnce(); err != nil {
			again = s.restart(err, delay)
			delay = min(delay*2, retryBackoffMax)
		}
	}
}

// restart is what follows a run that err stopped: after delay, the session
// is read from the ledger again, and it reports whether the session can
// run again. A final err, a shutdown or a failed read forgets the session.
func (s *sess) restart(err error, delay time.Duration) bool {
	slog.Error("session run stopped", "area", telemetry.AreaRuntime, "session", s.id, "error", err)
	final := errors.Is(err, errStopped) || errors.Is(err, errDiverged) || errors.Is(err, ledger.ErrFenced)
	if !final {
		wait, cancel := context.WithTimeout(s.e.ctx, delay)
		<-wait.Done()
		cancel()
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
// then runs live until the session suspends or ends. Its turns run
// on a goroutine of its own, which a step that cannot go on ends (run.exit)
// with why. again says the session suspended with wakes in its mailbox, so
// it runs again at once.
func (s *sess) runOnce() (again bool, err error) {
	s.mu.Lock()
	if s.end != nil {
		s.mu.Unlock()
		return s.settle()
	}
	r := &run{e: s.e, s: s, root: s.rec.Root, state: s.state, steps: s.steps, partial: s.partial}
	s.state, s.steps, s.partial = nil, nil, nil
	s.mu.Unlock()
	var result string
	var runErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer r.drop()
		result, runErr = r.turns()
	}()
	<-done
	if r.stopped != nil {
		return false, r.stopped
	}
	if errors.Is(runErr, errSuspended) {
		return s.suspend(r.state)
	}
	if err := s.finish(r.state, result, runErr); err != nil {
		return false, err
	}
	return s.settle()
}

// suspend logs the session's State and the wakes it did not take, so the
// next run starts from them. again says wakes came in meanwhile.
func (s *sess) suspend(st *sessionState) (again bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := ledger.Entry{Kind: kindSuspend, Value: encode(suspended{State: st, Mail: s.mail})}
	if err := s.append([]ledger.Entry{entry}, nil); err != nil {
		return false, err
	}
	s.state, s.status = st, st.status()
	s.running = len(s.mail) > 0
	return s.running, nil
}

// finish logs how the session ended, and whether it closed, which a close
// that came in after the session's last wake does too.
func (s *sess) finish(st *sessionState, result string, runErr error) error {
	end := ended{Status: st.status()}
	if st.Parent != "" {
		job := jobEnd(s.id, result, runErr)
		end.Job = &job
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	closed := st.Phase == phaseClosed || slices.ContainsFunc(s.mail, func(q queued) bool { return q.Wake.Kind == session.WakeClose })
	entries := []ledger.Entry{{Kind: kindEnd, Value: encode(end)}}
	if closed {
		entries = append(entries, ledger.Entry{Kind: kindClosed})
	}
	if err := s.append(entries, nil); err != nil {
		return err
	}
	s.end, s.closed, s.status = &end, closed, end.Status
	return nil
}

// settle does what the ended session owes, logging each once it is done:
// a task session tells its parent how it ended; a closed one closes its
// children, forgets the messages it saved in the agent's brain, and
// deletes its credentials. One that fails stops the run, which does it
// again after a backoff. again says a close came in meanwhile.
func (s *sess) settle() (again bool, err error) {
	s.mu.Lock()
	end, parent, deliver, clean := s.end, s.rec.Parent, s.end.Job != nil && !s.delivered, s.closed && !s.cleaned
	s.mu.Unlock()
	if deliver {
		err = s.e.wake(parent, session.Wake{Kind: session.WakeJob, Job: *end.Job})
		if err == nil {
			err = s.mark(kindDelivered, &s.delivered)
		}
	}
	if clean && err == nil {
		err = s.e.cleanUp(s.id)
		if err == nil {
			err = s.mark(kindCleaned, &s.cleaned)
		}
	}
	if err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.running = s.owes()
	return s.running, nil
}

// mark logs a marker of kind and sets done once it is logged.
func (s *sess) mark(kind ledger.Kind, done *bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.append([]ledger.Entry{{Kind: kind}}, nil); err != nil {
		return err
	}
	*done = true
	return nil
}
