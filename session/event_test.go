package session_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/session"
)

// TestEvent_onlyDeltasAndToolUpdatesAreLive: a delta and a tool's progress
// update go only to the subscribers that listen; a message is stored.
func TestEvent_onlyDeltasAndToolUpdatesAreLive(t *testing.T) {
	t.Parallel()
	// Act
	delta := session.Event{Type: session.EventMessage, Delta: true}.Live()
	update := session.Event{Type: session.EventToolUpdate}.Live()
	message := session.Event{Type: session.EventMessage}.Live()

	// Assert
	if !delta || !update || message {
		t.Fatalf("live: delta %v, update %v, message %v; want true, true, false", delta, update, message)
	}
}
