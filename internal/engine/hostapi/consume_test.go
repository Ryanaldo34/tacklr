package hostapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/internal/engine/hostapi"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	wire "github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// eventBus is an event bus in memory: the messages it has, in the order
// it took them.
type eventBus struct {
	mu   sync.Mutex
	msgs []bus.Message
	took chan struct{}
}

func newBus() *eventBus { return &eventBus{took: make(chan struct{}, 1)} }

func (b *eventBus) Publish(_ context.Context, msgs []bus.Message) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.msgs = append(b.msgs, msgs...)
	select {
	case b.took <- struct{}{}:
	default:
	}
	return len(msgs), nil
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

// replies are the replies of the model among ps, in order.
func replies(ps []session.Published) []string {
	var out []string
	for _, p := range ps {
		if p.Event != nil && p.Event.Type == session.EventMessage && strings.HasPrefix(p.Event.Content, "re: ") {
			out = append(out, p.Event.Content)
		}
	}
	return out
}

// rejections are the rejections among ps, in order.
func rejections(ps []session.Published) []session.Published {
	return slices.DeleteFunc(slices.Clone(ps), func(p session.Published) bool { return p.Rejection == nil })
}

// commandQueue is a queue of commands in memory: Receive takes the next
// batch sent, and each Ack is sent on acks. It fails the next fails
// receives and ackFails acks.
type commandQueue struct {
	batches        chan []bus.Delivery
	acks           chan []bus.Delivery
	mu             sync.Mutex
	fails, ackFail int
}

func newQueue() *commandQueue {
	return &commandQueue{batches: make(chan []bus.Delivery, 8), acks: make(chan []bus.Delivery, 8)}
}

func (q *commandQueue) Receive(ctx context.Context) ([]bus.Delivery, error) {
	q.mu.Lock()
	failing := q.fails > 0
	q.fails--
	q.mu.Unlock()
	if failing {
		return nil, errors.New("queue: unavailable")
	}
	select {
	case b := <-q.batches:
		return b, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (q *commandQueue) Ack(_ context.Context, ds []bus.Delivery) error {
	q.acks <- ds
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ackFail--; q.ackFail >= 0 {
		return errors.New("queue: ack refused")
	}
	return nil
}

// acked waits for the next ack and returns the receipts it acked.
func (q *commandQueue) acked(t *testing.T) []string {
	t.Helper()
	select {
	case ds := <-q.acks:
		var out []string
		for _, d := range ds {
			out = append(out, d.Receipt)
		}
		return out
	case <-t.Context().Done():
		t.Fatal("no ack")
		return nil
	}
}

// queued is c as a queue message from the service svc of tenant acme,
// its receipt c's ID.
func queued(c wire.Command) bus.Delivery {
	body, _ := json.Marshal(c)
	return bus.Delivery{Body: body, Receipt: c.ID, Attributes: map[string]string{"subject": "svc", "claims": `{"tenant":"acme"}`}}
}

// echoes is a model that answers each prompt "re: " and its text.
func echoes(t *testing.T) string {
	t.Helper()
	return openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		return openaitest.Text("re: " + openaitest.LastMessage(msgs).Content)
	})
}

// TestConsume_aQueuedCommandRunsForTheCallerItsAttributesNameAndIsAckedOnceDone:
// a batch's create and prompt run for the caller and claims the
// message's attributes name, in order, are acked once both are done, and
// the turn's events reach the bus.
func TestConsume_aQueuedCommandRunsForTheCallerItsAttributesNameAndIsAckedOnceDone(t *testing.T) {
	t.Parallel()
	// Arrange
	var mu sync.Mutex
	var asked []string
	events, q := newBus(), newQueue()
	m, host := authorizing(func(az agenthost.Authorize) agenthost.Decision {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, az.Action+" by "+az.Caller.Subject+" of "+az.Caller.Claims["tenant"].(string))
		return agenthost.Decision{Allow: true}
	})
	serveQueue(t, m, registrytest.Secrets(echoes(t)), host, events, q)

	// Act
	q.batches <- []bus.Delivery{
		queued(wire.Command{ID: "c1", Action: wire.ActionCreate, Session: "s1"}),
		queued(wire.Command{ID: "c2", Action: wire.ActionPrompt, Session: "s1", Prompt: session.Prompt{Text: "hi"}}),
	}
	acked := q.acked(t)
	_, got := events.until(t, func(ps []session.Published) bool { return len(replies(ps)) == 1 })

	// Assert
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(acked, []string{"c1", "c2"}) || !slices.Equal(asked, []string{"create by svc of acme", "prompt by svc of acme"}) {
		t.Fatalf("acked %v after the agent host authorized %v; want both, run for svc of acme", acked, asked)
	}
	if got[0].Session != "s1" || !slices.Equal(replies(got), []string{"re: hi"}) {
		t.Fatalf("the bus has %+v; want s1's turn", got)
	}
}

// consuming is the host API of an engine over a memory ledger with no
// agent host registered, publishing on events when set, consuming q
// until the test ends.
func consuming(t *testing.T, events bus.Publisher, q bus.Queue) {
	t.Helper()
	e, err := engine.New(engine.Config{Ledger: memory.New(), Registry: registry.New(registry.Config{}), Addr: "proc", Backoff: time.Millisecond, Bus: events})
	if err != nil {
		t.Fatal(err)
	}
	s := hostapi.New(hostapi.Config{Engine: e, Queue: q, SubjectAttribute: "subject", ClaimsAttribute: "claims", Backoff: time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	consumed := make(chan error, 1)
	go func() { consumed <- s.Consume(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-consumed; !errors.Is(err, context.Canceled) {
			t.Errorf("consume ended with %v; want its context's end", err)
		}
	})
}

// TestConsume_aRejectedCommandIsPublishedThenAcked: a message that is no
// command, a command the queue does not take and one the engine refuses
// are published as rejections, keyed by their session (none for a
// message that names none), then acked.
func TestConsume_aRejectedCommandIsPublishedThenAcked(t *testing.T) {
	t.Parallel()
	// Arrange
	events, q := newBus(), newQueue()
	consuming(t, events, q)

	// Act
	q.batches <- []bus.Delivery{
		{Body: []byte("not json"), Receipt: "r1"},
		queued(wire.Command{ID: "c2", Action: wire.ActionStatus, Session: "s1"}),
		queued(wire.Command{ID: "c3", Action: wire.ActionPrompt, Session: "nope", Prompt: session.Prompt{Text: "hi"}}),
	}
	acked := q.acked(t)
	msgs, got := events.until(t, func(ps []session.Published) bool { return len(rejections(ps)) == 3 })

	// Assert
	type rejected struct {
		command string
		root    session.ID
		kind    session.RejectionKind
	}
	var published []rejected
	for i, p := range got {
		if msgs[i].Key == bus.Token(string(p.Root)) {
			published = append(published, rejected{p.Command, p.Root, p.Rejection.Kind})
		}
	}
	want := []rejected{{"", "", session.RejectInvalid}, {"c2", "s1", session.RejectInvalid}, {"c3", "nope", session.RejectNotFound}}
	if !slices.Equal(published, want) || !slices.Equal(acked, []string{"r1", "c2", "c3"}) {
		t.Fatalf("published %+v, acked %v; want %+v, keyed by their sessions, and every message acked", published, acked, want)
	}
}

// TestConsume_aQueueThatFailsIsReceivedFromAgain: a queue whose receives
// and an ack fail goes on with its next batch; with no bus, a rejected
// command is acked with the rest of its batch.
func TestConsume_aQueueThatFailsIsReceivedFromAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	q := newQueue()
	q.fails, q.ackFail = 2, 1
	consuming(t, nil, q)

	// Act
	q.batches <- []bus.Delivery{queued(wire.Command{ID: "c1", Action: wire.ActionCreate, Session: "s1"})}
	q.batches <- []bus.Delivery{queued(wire.Command{ID: "c2", Action: wire.ActionHead, Session: "s1"}), queued(wire.Command{ID: "c3", Action: wire.ActionInterrupt, Session: "s1"})}
	first, second := q.acked(t), q.acked(t)

	// Assert
	if !slices.Equal(first, []string{"c1"}) || !slices.Equal(second, []string{"c2", "c3"}) {
		t.Fatalf("acked %v then %v; want each batch acked once it ran", first, second)
	}
}
