package engine

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"strconv"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/session"
)

// outboxLocked starts the session's publisher when the engine has a bus,
// the bus does not have the session's logged events, and it does not
// run: its goroutine publishes them, in order, then records the Seq it
// published through in the ledger (ledger.Store.Publish), until it is
// through the events the session logged. Call it with s.mu and s.stream
// held.
func (s *sess) outboxLocked() {
	if s.e.cfg.Bus == nil || s.publishing || s.published >= s.loggedThrough {
		return
	}
	s.publishing = true
	root := s.rec.Root
	s.e.wg.Go(func() { s.publishAll(root) })
}

// publishAll publishes the session's logged events, of the tree of root,
// until the bus has every one of them, the session is gone from the
// ledger or the engine shuts down: a batch that fails publishes again
// after a backoff (retry), from the first event the bus did not take.
// Once it is through, the session may leave memory.
func (s *sess) publishAll(root session.ID) {
	ctx := s.e.ctx
	for {
		s.stream.Lock()
		from, to := s.published, s.loggedThrough
		s.stream.Unlock()
		if from >= to && s.publishedAll() {
			return
		}
		var through session.Seq
		gone := false
		err := retry(ctx, s.e.cfg.Backoff, func() error {
			s.stream.Lock()
			to := s.loggedThrough
			s.stream.Unlock()
			var reason string
			var err error
			through, reason, err = s.publishBatch(ctx, root, from, to)
			from = max(from, through)
			if gone = errors.Is(err, ledger.ErrNotFound); gone {
				return nil
			}
			busFailed(ctx, s.id, reason, err)
			return err
		})
		if err != nil || gone {
			return
		}
		s.stream.Lock()
		s.published = max(s.published, through)
		s.stream.Unlock()
	}
}

// publishedAll ends the session's publisher once it is through the
// events the session logged, and reports whether it did: the session may
// leave memory then.
func (s *sess) publishedAll() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stream.Lock()
	done := s.published >= s.loggedThrough
	s.publishing = !done
	s.stream.Unlock()
	if done {
		s.evict()
	}
	return done
}

// publishBatch publishes the session's events after from through to, at
// most recentEvents entries of its log, on the bus, then records in the
// ledger the Seq it read through, which it returns. When the bus takes
// only the first of them, it records the Seq of the last it took, and
// fails: the next batch starts after it, so the events stay in order. It
// fails with the reason, publish or ledger, and the error of the bus or
// the ledger, and returns the Seq the ledger recorded, zero for none.
func (s *sess) publishBatch(ctx context.Context, root session.ID, from, to session.Seq) (session.Seq, string, error) {
	entries, through, err := s.eventEntries(ctx, from, to)
	msgs, decodeErr := messages(s.id, root, entries)
	err = cmp.Or(err, decodeErr)
	var pubErr error
	if err == nil && len(msgs) > 0 {
		var n int
		if n, pubErr = s.e.cfg.Bus.Publish(ctx, msgs); pubErr != nil {
			if n == 0 {
				return 0, "publish", pubErr
			}
			through = entries[n-1].Seq
		}
	}
	if err == nil {
		err = s.e.cfg.Ledger.Publish(ctx, s.id, through)
	}
	if err != nil {
		return 0, "ledger", err
	}
	if pubErr != nil {
		return through, "publish", pubErr
	}
	return through, "ledger", nil
}

// messages are the bus messages of entries, events of session id of the
// tree of root: each keyed by root, so a tree's events arrive in order,
// and named by its session and seq, so the bus drops one published again.
// One whose message would pass bus.MaxBody is its seq alone, marked
// omitted. It fails with the error of an entry it cannot decode.
func messages(id, root session.ID, entries []ledger.Entry) ([]bus.Message, error) {
	msgs := make([]bus.Message, 0, len(entries))
	var err error
	for _, en := range entries {
		ev, decodeErr := eventOf(id, en)
		err = cmp.Or(err, decodeErr)
		p := session.Published{Session: id, Root: root, Seq: en.Seq, Event: &ev}
		body := encode(p)
		if len(body) > bus.MaxBody {
			p.Event, p.Omitted = nil, true
			body = encode(p)
		}
		msgs = append(msgs, bus.Message{Key: bus.Token(string(root)), ID: bus.Token(string(id), strconv.FormatUint(uint64(en.Seq), 10)), Body: body})
	}
	return msgs, err
}

// eventEntries is the session's event entries after after through to,
// and the Seq it read through: from its recent events when it keeps every
// one of them, else from its log, recentEvents entries at most.
func (s *sess) eventEntries(ctx context.Context, after, to session.Seq) ([]ledger.Entry, session.Seq, error) {
	s.stream.Lock()
	recent, from := s.recent, s.recentFrom
	s.stream.Unlock()
	if after+1 >= from {
		return recentBetween(recent, after, to), to, nil
	}
	to = min(to, after+recentEvents)
	entries, err := s.e.cfg.Ledger.Read(ctx, s.id, after+1, to, kindEvent)
	return entries, to, err
}

// Reject publishes r, the rejection of the queue command cmd for session
// id, on the engine's bus, keyed by the root of id's tree (id itself when
// the ledger does not have it), until the bus has it: a publish that
// fails runs again after a backoff. Its message is named by delivery, the
// queue's delivery of the command (bus.Delivery.Receipt), so the bus
// dedupes only the same rejection published again. Without a bus it does
// nothing. It fails with ctx's error once ctx ends first.
func (e *Engine) Reject(ctx context.Context, delivery, cmd string, id session.ID, r *session.Rejection) error {
	if e.cfg.Bus == nil {
		return nil
	}
	root, err := e.Root(ctx, id)
	if err != nil {
		root = id
	}
	msg := bus.Message{Key: bus.Token(string(root)), ID: bus.Token("rejection", delivery), Body: encode(session.Published{Session: id, Root: root, Command: cmd, Rejection: r})}
	return retry(ctx, e.cfg.Backoff, func() error {
		_, err := e.cfg.Bus.Publish(ctx, []bus.Message{msg})
		busFailed(ctx, id, "rejection", err)
		return err
	})
}

// busFailed logs and counts err, a publish on the bus for session id
// that failed for reason and runs again, unless it is nil or ctx ended.
func busFailed(ctx context.Context, id session.ID, reason string, err error) {
	if err == nil || ctx.Err() != nil {
		return
	}
	slog.Warn("publishing on the event bus failed; it runs again", "area", telemetry.AreaRuntime, "session", id, "reason", reason, "error", err)
	failures, _ := telemetry.Meter().Int64Counter(telemetry.MetricBusFailures, metric.WithDescription("Publishes on the event bus that failed, which run again, by reason"))
	failures.Add(ctx, 1, metric.WithAttributes(attribute.String(telemetry.LabelReason, reason)))
}
