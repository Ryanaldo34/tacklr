package engine_test

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// stateOf is the value of key in the session's user state as c's call
// sees it, and whether it is set.
func stateOf(c registrytest.Call, key string) (string, bool) {
	var got agenthost.Value
	_, _ = c.Ask("", agenthost.TypeStateGet, agenthost.Key{Key: key}, &got)
	var v string
	_ = json.Unmarshal(got.Value, &v)
	return v, got.Found
}

// TestAgentHost_aToolRunsInItsAgentHostThroughTheEnginesHooks: an agent
// host tool's output reaches the model, its update reaches a live
// subscriber, and its state writes commit for the next call, which reads
// them; a failed call's writes are dropped. A Before in the agent host
// that denies, from the session's user state, fails its call for the
// model, one that fails fails its call, and an After in the agent host
// rewrites a call's result.
func TestAgentHost_aToolRunsInItsAgentHostThroughTheEnginesHooks(t *testing.T) {
	t.Parallel()
	// Arrange
	set := func(c registrytest.Call, key, value string) {
		raw, _ := json.Marshal(value)
		_, _ = c.Ask("", agenthost.TypeStateSet, agenthost.StateSet{Key: key, Value: raw}, new(struct{}))
	}
	tools := map[string]func(registrytest.Call){
		"store": func(c registrytest.Call) {
			_ = c.Notify("", agenthost.TypeUpdate, agenthost.Update{Message: "saving"})
			set(c, "plan", "v1")
			plan, _ := stateOf(c, "plan")
			_, _ = c.End(agenthost.End{Output: "saved " + plan})
		},
		"doom": func(c registrytest.Call) {
			_, _ = c.Ask("", agenthost.TypeStateDelete, agenthost.Key{Key: "plan"}, new(struct{}))
			set(c, "tier", "free")
			_, _ = c.End(agenthost.End{Error: &agenthost.Error{Kind: "failed", Text: "doomed"}})
		},
		"read": func(c registrytest.Call) {
			plan, _ := stateOf(c, "plan")
			_, tier := stateOf(c, "tier")
			_, _ = c.End(agenthost.End{Output: fmt.Sprintf("plan %v, tier set %v", plan, tier)})
		},
		"audit": func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "audited"}) },
		"drop":  func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "dropped"}) },
		"wipe":  func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "wiped"}) },
	}
	middleware := func(_ string, inv agenthost.Invocation) (any, *agenthost.Error) {
		switch inv.Tool {
		case "audit":
			return agenthost.Output{Output: inv.Output + " (checked)"}, nil
		case "drop":
			return agenthost.Instructions{Instructions: []agenthost.Instruction{{Kind: agenthost.InstructDeny, Reason: "drops are off for " + string(inv.Values["account"])}}}, nil
		}
		return nil, &agenthost.Error{Kind: "failed", Text: "policy store down"}
	}
	manifest := registrytest.Manifest("store", "doom", "read", "audit", "drop", "wipe")
	manifest.Tools[3].Middleware.After = true
	manifest.Tools[4].Middleware.Before = true
	manifest.Tools[5].Middleware.Before = true
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch openaitest.LastMessage(msgs).Content {
		case "go":
			return openaitest.Calls(openaitest.Call("s1", "store", `{}`))
		case "saved v1":
			return openaitest.Calls(openaitest.Call("d1", "doom", `{}`))
		case "doom: doomed":
			return openaitest.Calls(openaitest.Call("r1", "read", `{}`))
		case "plan v1, tier set false":
			return openaitest.Calls(openaitest.Call("a1", "audit", `{}`), openaitest.Call("x1", "drop", `{}`), openaitest.Call("w1", "wipe", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, manifest, registrytest.Tools{Tools: tools, Middleware: middleware})
	id := create(t, e, session.Create{State: map[string]any{"account": "free"}})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	updated := slices.ContainsFunc(evs, func(ev session.Event) bool {
		return ev.Type == session.EventToolUpdate && ev.Content == "saving" && ev.MessageID == "s1"
	})
	got := results(evs)
	if !updated || len(got) != 6 || !slices.Equal(got[:3], []string{"saved v1", "doom: doomed", "plan v1, tier set false"}) || last(evs).Type != session.EventComplete {
		t.Fatalf("results %q, update sent %v, end %+v; want the store's output and update, the doom's writes dropped", got, updated, last(evs))
	}
	guarded := slices.Sorted(slices.Values(got[3:]))
	want := []string{"audited (checked)", `drop: denied: drops are off for "free". Do not retry this tool unless the task can proceed another way`, "wipe: policy store down"}
	if !slices.Equal(guarded, want) {
		t.Fatalf("results %q; want %q", guarded, want)
	}
}
