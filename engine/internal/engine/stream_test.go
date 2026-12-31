package engine_test

import (
	"fmt"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/engine/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// TestEngine_everySubscriberReadsEveryEventHoweverLateItJoins: a subscriber
// that follows a turn, and one that joins once its events are more than an
// owner keeps in memory, both read each of them in order.
func TestEngine_everySubscriberReadsEveryEventHoweverLateItJoins(t *testing.T) {
	t.Parallel()
	// Arrange
	const n = 300
	calls := make([]message.ToolCall, n)
	for i := range calls {
		calls[i] = openaitest.Call(fmt.Sprintf("c%d", i), "echo", `{}`)
	}
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Role == message.RoleTool {
			return openaitest.Text("done")
		}
		return openaitest.Calls(calls...)
	})
	m := registrytest.Manifest("echo")
	m.Models[0].Window = 1 << 20
	e, _ := hosted(t, model, m, registrytest.Tools{Tools: map[string]func(registrytest.Call){"echo": func(c registrytest.Call) {
		_, _ = c.End(agenthost.End{Output: "ok"})
	}}})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, session.Create{})
	if err != nil {
		t.Fatal(err)
	}
	early, err := e.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	results := func(sub *engine.Subscription) int {
		got := 0
		until(t, sub, func(ev session.Event) bool {
			if ev.Type == session.EventToolResult {
				got++
			}
			return ev.Type == session.EventComplete || ev.Type == session.EventError
		})
		return got
	}

	// Act
	if err := e.Prompt(ctx, id, "", session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	followed := results(early)
	late, err := e.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	joined := results(late)

	// Assert
	if followed != n || joined != n {
		t.Fatalf("the subscriber that followed read %d results, the late one %d; want %d each", followed, joined, n)
	}
}
