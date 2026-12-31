package session_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/session"
)

func TestAsk_kindSaysWhatItAsks(t *testing.T) {
	t.Parallel()
	permission := session.Ask{Permission: &session.PermissionAsk{Tool: "send"}}
	question := session.Ask{Question: &session.QuestionAsk{Text: "Which?"}}

	if permission.Kind() != "permission" || question.Kind() != "question" {
		t.Errorf("kinds = %q, %q", permission.Kind(), question.Kind())
	}
}
