package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"

	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/session"
)

// liveBuffer is how many deltas a subscriber can be behind before it misses
// some.
const liveBuffer = 256

// subscriber is one subscription's place in its session's stream: what the
// session sent it that it has not passed on, in the order the session
// emitted it. The session's mutex guards queue.
type subscriber struct {
	queue []streamed
	ready chan struct{}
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
	s.mu.Lock()
	defer s.mu.Unlock()
	for sub := range s.subs {
		if len(sub.queue) < liveBuffer {
			sub.queue = append(sub.queue, streamed{delta: &ev})
			sub.signal()
		}
	}
}

// logged tells the session's subscribers that the log has events through
// its tail. Call it with s.mu held.
func (s *sess) logged() {
	for sub := range s.subs {
		if n := len(sub.queue); n > 0 && sub.queue[n-1].delta == nil {
			sub.queue[n-1].upTo = s.tail
		} else {
			sub.queue = append(sub.queue, streamed{upTo: s.tail})
		}
		sub.signal()
	}
}

// Subscribe is the session's events after after, then each new one as the
// session emits it: the events it logs, and the model's deltas between
// them, which are never logged. A subscriber keeps the session in
// memory. Only the session's owner streams it: it fails with
// session.ErrNotFound, and with an *OwnerError.
func (e *Engine) Subscribe(ctx context.Context, id session.ID, after session.Seq) (*Subscription, error) {
	s, err := e.client(ctx, id)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	events := make(chan session.Event)
	sub := &subscriber{ready: make(chan struct{}, 1)}
	if s.subs == nil {
		s.subs = map[*subscriber]struct{}{}
	}
	s.subs[sub] = struct{}{}
	if s.tail > after {
		sub.queue = []streamed{{upTo: s.tail}}
	}
	s.mu.Unlock()
	out := &Subscription{events: events, cancel: cancel}
	go func() {
		defer close(events)
		err := s.follow(ctx, sub, after, events)
		s.mu.Lock()
		delete(s.subs, sub)
		s.evict()
		s.mu.Unlock()
		out.mu.Lock()
		out.err = err
		out.mu.Unlock()
	}()
	return out, nil
}

// follow sends sub's queue to out until ctx ends: each delta, and the logged
// events after after through each upTo, from the session's recent events or,
// for those it no longer keeps, from the log.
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
		s.mu.Lock()
		queue, recent, from := sub.queue, s.recent[:len(s.recent):len(s.recent)], s.recentFrom
		sub.queue = nil
		s.mu.Unlock()
		for _, it := range queue {
			if it.delta != nil {
				if !send(*it.delta) {
					return nil
				}
				continue
			}
			bySeq := func(en ledger.Entry, seq session.Seq) int { return cmp.Compare(en.Seq, seq) }
			i, _ := slices.BinarySearchFunc(recent, after+1, bySeq)
			j, _ := slices.BinarySearchFunc(recent, it.upTo+1, bySeq)
			entries := recent[i:max(i, j)]
			if after+1 < from {
				var err error
				if entries, err = s.e.cfg.Ledger.Read(ctx, s.id, after+1, it.upTo, kindEvent); err != nil {
					return cmp.Or(ctx.Err(), err)
				}
			}
			for _, en := range entries {
				var ev session.Event
				if err := json.Unmarshal(en.Value, &ev); err != nil {
					return fmt.Errorf("session %s event %d: %w", s.id, en.Seq, err)
				}
				if !send(ev) {
					return nil
				}
			}
			after = max(after, it.upTo)
		}
		select {
		case <-sub.ready:
		case <-ctx.Done():
			return nil
		}
	}
}

// Subscription is one subscriber's events.
type Subscription struct {
	events <-chan session.Event
	cancel context.CancelFunc
	mu     sync.Mutex
	err    error
}

// Events are the session's events; the channel closes when Close is
// called or delivery stops.
func (s *Subscription) Events() <-chan session.Event { return s.events }

// Err is why Events closed: nil when the subscriber closed it, else the
// error that stopped delivery (a log read or decode failure). Call it after
// Events closes.
func (s *Subscription) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Close stops the subscription.
func (s *Subscription) Close() {
	s.cancel()
}
