package engine

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/session"
)

// liveBuffer is how many deltas a subscriber can be behind before it misses
// some.
const liveBuffer = 256

// subscriber is one subscription's place in its session's stream: what the
// session sent it that it has not passed on, in the order the session
// emitted it, and stop, which ends it with err. The session's stream
// mutex guards queue and err.
type subscriber struct {
	queue []streamed
	ready chan struct{}
	stop  context.CancelFunc
	err   error
}

// streamed is one item of a subscriber's queue: a delta, or the events the
// log has through upTo.
type streamed struct {
	delta *session.Event
	upTo  session.Seq
}

// signal wakes the subscriber's goroutine.
func (sub *subscriber) signal() {
	select {
	case sub.ready <- struct{}{}:
	default:
	}
}

// publish sends a delta to the session's subscribers. A subscriber that is
// liveBuffer deltas behind misses it; the complete event it reads from the
// log has the full text.
func (s *sess) publish(ev session.Event) {
	s.stream.Lock()
	defer s.stream.Unlock()
	for sub := range s.subs {
		if len(sub.queue) < liveBuffer {
			sub.queue = append(sub.queue, streamed{delta: &ev})
			sub.signal()
		}
	}
}

// logged keeps events, the event entries of an append, among the
// session's recent ones, and tells its subscribers and its publisher
// (outboxLocked) that the log has events through the session's tail. Call
// it with s.mu held.
func (s *sess) logged(events []ledger.Entry) {
	s.stream.Lock()
	defer s.stream.Unlock()
	s.recent = append(s.recent, events...)
	if drop := len(s.recent) - recentEvents; drop > 0 {
		s.recentFrom = s.recent[drop-1].Seq + 1
		s.recent = s.recent[drop:]
	}
	s.loggedThrough = s.tail
	for sub := range s.subs {
		if n := len(sub.queue); n > 0 && sub.queue[n-1].delta == nil {
			sub.queue[n-1].upTo = s.tail
		} else {
			sub.queue = append(sub.queue, streamed{upTo: s.tail})
		}
		sub.signal()
	}
	s.outboxLocked()
}

// endSubscribers ends the session's subscriptions with err: the session
// stopped for good.
func (s *sess) endSubscribers(err error) {
	s.stream.Lock()
	defer s.stream.Unlock()
	for sub := range s.subs {
		sub.err = err
		sub.stop()
	}
}

// Subscribe is the session's events after after, then each new one as the
// session emits it: the events it logs, and the model's deltas between
// them, which are never logged. A subscriber keeps the session in memory
// until it closes, its ctx ends, the engine shuts down or the session is
// gone. Only the
// session's owner streams it: it fails with ledger.ErrNotFound, and with
// an *OwnerError.
func (e *Engine) Subscribe(ctx context.Context, id session.ID, after session.Seq) (*Subscription, error) {
	s, err := e.client(ctx, id)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(e.ctx, cancel)
	events := make(chan session.Event)
	sub := &subscriber{ready: make(chan struct{}, 1), stop: cancel}
	if s.tail > after {
		sub.queue = []streamed{{upTo: s.tail}}
	}
	s.stream.Lock()
	if s.subs == nil {
		s.subs = map[*subscriber]struct{}{}
	}
	s.subs[sub] = struct{}{}
	s.stream.Unlock()
	s.mu.Unlock()
	out := &Subscription{events: events, cancel: cancel}
	e.wg.Go(func() {
		defer cancel()
		defer stop()
		err := s.follow(ctx, sub, after, events)
		s.stream.Lock()
		delete(s.subs, sub)
		out.err = cmp.Or(err, sub.err)
		s.stream.Unlock()
		s.mu.Lock()
		s.evict()
		s.mu.Unlock()
		close(events)
	})
	return out, nil
}

// follow sends sub's queue to out until ctx ends: each delta, and the
// logged events after after through each upTo, from the session's recent
// events or, for those it no longer keeps, from the log, recentEvents
// entries at a time.
func (s *sess) follow(ctx context.Context, sub *subscriber, after session.Seq, out chan<- session.Event) error {
	send := func(ev session.Event) bool {
		select {
		case out <- ev:
			return true
		case <-ctx.Done():
			return false
		}
	}
	for {
		s.stream.Lock()
		queue := sub.queue
		sub.queue = nil
		s.stream.Unlock()
		for _, it := range queue {
			if it.delta != nil {
				if !send(*it.delta) {
					return nil
				}
				continue
			}
			for after < it.upTo {
				entries, to, err := s.eventEntries(ctx, after, it.upTo)
				if err != nil {
					return cmp.Or(ctx.Err(), err)
				}
				for _, en := range entries {
					ev, err := eventOf(s.id, en)
					if err != nil {
						return err
					}
					if !send(ev) {
						return nil
					}
				}
				after = to
			}
		}
		select {
		case <-sub.ready:
		case <-ctx.Done():
			return nil
		}
	}
}

// recentBetween is the entries of recent, which are in Seq order, after
// after through to.
func recentBetween(recent []ledger.Entry, after, to session.Seq) []ledger.Entry {
	bySeq := func(en ledger.Entry, seq session.Seq) int { return cmp.Compare(en.Seq, seq) }
	i, _ := slices.BinarySearchFunc(recent, after+1, bySeq)
	j, _ := slices.BinarySearchFunc(recent, to+1, bySeq)
	return recent[i:j]
}

// Subscription is one subscriber's events.
type Subscription struct {
	events <-chan session.Event
	cancel context.CancelFunc
	err    error
}

// Events are the session's events; the channel closes when Close is
// called, the Subscribe context ends, the engine shuts down, or delivery
// stops.
func (s *Subscription) Events() <-chan session.Event { return s.events }

// Err is why Events closed: nil when the subscription was closed, its
// context ended or the engine shut down, else the error that stopped
// delivery (a log read or decode failure) or why the session is gone:
// deleted, or no longer read from the ledger. Call it after Events
// closes.
func (s *Subscription) Err() error { return s.err }

// Close stops the subscription.
func (s *Subscription) Close() {
	s.cancel()
}

// eventOf is the event of en, an event entry of session id's log, with
// its Seq.
func eventOf(id session.ID, en ledger.Entry) (session.Event, error) {
	var ev session.Event
	err := decode(id, fmt.Sprintf("entry %d", en.Seq), en.Value, &ev)
	ev.Seq = en.Seq
	return ev, err
}
