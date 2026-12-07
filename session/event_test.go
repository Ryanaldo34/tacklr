package session_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/session"
)

// TestEvent_onlyDeltasToolUpdatesAndRetriesAreLive: a delta, a tool's
// progress update and a side effect that runs again go only to the
// subscribers that listen; a message is stored.
func TestEvent_onlyDeltasToolUpdatesAndRetriesAreLive(t *testing.T) {
	t.Parallel()
	// Act
	delta := session.Event{Type: session.EventMessage, Delta: true}.Live()
	update := session.Event{Type: session.EventToolUpdate}.Live()
	retrying := session.Event{Type: session.EventRetrying}.Live()
	message := session.Event{Type: session.EventMessage}.Live()

	// Assert
	if !delta || !update || !retrying || message {
		t.Fatalf("live: delta %v, update %v, retrying %v, message %v; want true, true, true, false", delta, update, retrying, message)
	}
}

// TestAsk_kindNamesWhatItAsks: an ask is a permission's or a question's.
func TestAsk_kindNamesWhatItAsks(t *testing.T) {
	t.Parallel()
	// Act
	permission := session.Ask{Permission: &session.PermissionAsk{Tool: "deploy"}}.Kind()
	question := session.Ask{Question: &session.QuestionAsk{Text: "?"}}.Kind()

	// Assert
	if permission != "permission" || question != "question" {
		t.Fatalf("kinds %q, %q; want permission, question", permission, question)
	}
}
