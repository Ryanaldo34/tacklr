// Package bustest is an event bus in memory for the tests of the engine
// and its host API: a bus.Publisher that keeps what it takes, and fails
// as a vendor's bus does when a test asks it to.
package bustest

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/session"
)

// Bus is an event bus in memory: the messages it has, in the order it
// took them. It refuses the next Fails publishes, taking the first
// message of one of several, and every publish once Down; with Hold set,
// a publish waits until Hold closes. Set Fails and Hold before the bus
// is in use.
type Bus struct {
	Hold  chan struct{}
	Fails int
	mu    sync.Mutex
	msgs  []bus.Message
	down  bool
	took  chan struct{}
}

// New is an empty bus that takes every publish.
func New() *Bus { return &Bus{took: make(chan struct{}, 1)} }

// Publish publishes msgs on the bus.
func (b *Bus) Publish(_ context.Context, msgs []bus.Message) (int, error) {
	if b.Hold != nil {
		<-b.Hold
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	defer func() {
		select {
		case b.took <- struct{}{}:
		default:
		}
	}()
	if b.down {
		return 0, errors.New("bus: down")
	}
	if b.Fails > 0 {
		b.Fails--
		n := min(1, len(msgs)-1)
		b.msgs = append(b.msgs, msgs[:n]...)
		return n, errors.New("bus: unavailable")
	}
	b.msgs = append(b.msgs, msgs...)
	return len(msgs), nil
}

// Down takes the bus down: it refuses every publish from then on.
func (b *Bus) Down() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.down = true
}

// Until waits until done holds for the bus's messages, and returns them
// with their bodies. It fails t when the test ends first.
func (b *Bus) Until(t *testing.T, done func([]session.Published) bool) ([]bus.Message, []session.Published) {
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
