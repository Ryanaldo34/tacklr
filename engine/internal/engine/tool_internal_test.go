package engine

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/session"
)

// change is a tool of the agent host that counts its runs and says which
// path it ran on.
func change(name string, runs *atomic.Int32) func(registrytest.Call) {
	return func(c registrytest.Call) {
		var args struct {
			Path string `json:"path"`
		}
		_ = json.Unmarshal([]byte(c.Call.Arguments), &args)
		runs.Add(1)
		_, _ = c.End(agenthost.End{Output: name + " ran on " + args.Path})
	}
}

// guarded is the harness of session "s" whose agent host's tools, by
// name, have middleware before and after, which mw answers, and run as
// change does.
func guarded(t *testing.T, runs *atomic.Int32, mw func(typ string, inv agenthost.Invocation) (any, *agenthost.Error), names ...string) *harness {
	t.Helper()
	m := registrytest.Manifest(names...)
	tools := map[string]func(registrytest.Call){}
	for i, name := range names {
		m.Tools[i].Title = "Change {path}"
		m.Tools[i].Middleware = agenthost.Middleware{Before: true, After: true}
		tools[name] = change(name, runs)
	}
	return linked(t, agent{manifest: m, host: registrytest.Tools{Tools: tools, Middleware: mw}}, turn{ID: "s"})
}

// instructing answers before with the instructions decide gives the
// invocation, and after with the tool's output as it is.
func instructing(decide func(inv agenthost.Invocation) []agenthost.Instruction) func(string, agenthost.Invocation) (any, *agenthost.Error) {
	return func(typ string, inv agenthost.Invocation) (any, *agenthost.Error) {
		if typ == agenthost.TypeAfter {
			return agenthost.Output{Output: inv.Output}, nil
		}
		return agenthost.Instructions{Instructions: decide(inv)}, nil
	}
}

// TestMiddleware_anAskParksTheCallBeforeItsToolAndAnAllowRunsItOnce: a
// Before's ask parks the call before its tool runs, with its reason; the
// user's allow-once runs the tool once without Before running again, the
// round keeps the ask's instruction, and the tool's next call asks again.
func TestMiddleware_anAskParksTheCallBeforeItsToolAndAnAllowRunsItOnce(t *testing.T) {
	t.Parallel()
	// Arrange
	var runs, asked atomic.Int32
	h := guarded(t, &runs, instructing(func(agenthost.Invocation) []agenthost.Instruction {
		asked.Add(1)
		return []agenthost.Instruction{{Kind: agenthost.InstructAsk, Reason: "it writes files"}}
	}), "mutate")
	r := roundOf(t, h, state{}, call("m1", "mutate", `{"path":"/a"}`))
	in, parked := r.Calls[0].In, r.Calls[0].Out
	allowed := answered(in, session.Answer{Option: session.AllowOnce})

	// Act
	r.record(allowed, ran(t, h, state{}, allowed))
	again := ran(t, h, state{}, callIn{Tool: call("m2", "mutate", `{"path":"/b"}`)})

	// Assert
	want := &session.Ask{CallID: "m1", Permission: &session.PermissionAsk{Tool: "mutate", Title: "Change /a", Reason: "it writes files"}}
	if !reflect.DeepEqual(parked.Ask, want) || parked.Instruction != (instruction{Kind: instructAsk, Reason: "it writes files"}) {
		t.Fatalf("parked %+v (instruction %+v), want the ask", parked.Ask, parked.Instruction)
	}
	if got := r.Calls[0].Out; text(got) != "mutate ran on /a" || runs.Load() != 1 || asked.Load() != 2 || got.Instruction != parked.Instruction || again.Ask == nil {
		t.Fatalf("allowed %q (%+v), %d runs, %d befores, then %+v; want one run, Before once per call, and a new ask", text(got), got.Instruction, runs.Load(), asked.Load(), again.Ask)
	}
}

// TestMiddleware_theStrongestInstructionWinsWhateverTheOrder: a deny wins
// over an ask, which wins over a run, in either order; a deny is the
// model's correction, and the asks' reasons join.
func TestMiddleware_theStrongestInstructionWinsWhateverTheOrder(t *testing.T) {
	t.Parallel()
	ins := func(inv agenthost.Invocation) []agenthost.Instruction {
		first := agenthost.Instruction{Kind: agenthost.InstructRun}
		if inv.Tool == "rm" {
			first = agenthost.Instruction{Kind: agenthost.InstructDeny, Reason: "it deletes files"}
		}
		return []agenthost.Instruction{first, {Kind: agenthost.InstructAsk, Reason: "review"}, {Kind: agenthost.InstructAsk, Reason: "audit"}, {Kind: agenthost.InstructRun}}
	}
	reversed := func(inv agenthost.Invocation) []agenthost.Instruction {
		got := ins(inv)
		slices.Reverse(got)
		return got
	}
	for name, decide := range map[string]func(agenthost.Invocation) []agenthost.Instruction{"in order": ins, "reversed": reversed} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			var runs atomic.Int32
			h := guarded(t, &runs, instructing(decide), "rm", "ls")

			// Act
			denied := ran(t, h, state{}, callIn{Tool: call("r1", "rm", `{"path":"/a"}`)})
			asked := ran(t, h, state{}, callIn{Tool: call("l1", "ls", `{"path":"/a"}`)})

			// Assert
			if !denied.done() || !strings.HasPrefix(text(denied), "rm: denied: it deletes files") || denied.Instruction.Kind != instructDeny || asked.Ask == nil || !containsAll(asked.Ask.Permission.Reason, "review", "audit") {
				t.Fatalf("rm = %q, ls asked %+v; want rm denied and ls asking for both reasons", text(denied), asked.Ask)
			}
		})
	}
}

// TestMiddleware_theUsersAlwaysAnswersComeFirst: an always-answer is
// kept with the call that got it; once the session's State has it, an
// allow-always runs the tool's later calls its middleware asks for, but a
// deny still wins, and a reject-always rejects them.
func TestMiddleware_theUsersAlwaysAnswersComeFirst(t *testing.T) {
	t.Parallel()
	// Arrange
	var runs atomic.Int32
	h := guarded(t, &runs, instructing(func(inv agenthost.Invocation) []agenthost.Instruction {
		if inv.Tool == "mutate" && strings.Contains(inv.Arguments, "/prod") {
			return []agenthost.Instruction{{Kind: agenthost.InstructAsk}, {Kind: agenthost.InstructDeny, Reason: "production is off limits"}}
		}
		return []agenthost.Instruction{{Kind: agenthost.InstructAsk}}
	}), "mutate", "gate")
	st := state{Permissions: map[string]session.PermissionOption{"mutate": session.AllowAlways, "gate": session.RejectAlways}}

	// Act
	rejectedOnce := ran(t, h, state{}, answered(callIn{Tool: call("g1", "gate", `{"path":"/a"}`)}, session.Answer{Option: session.RejectAlways, Text: "use the staging copy"}))
	allowed := ran(t, h, st, callIn{Tool: call("m2", "mutate", `{"path":"/b"}`)})
	denied := ran(t, h, st, callIn{Tool: call("m3", "mutate", `{"path":"/prod"}`)})
	rejected := ran(t, h, st, callIn{Tool: call("g2", "gate", `{"path":"/b"}`)})

	// Assert
	if text(allowed) != "mutate ran on /b" || !strings.Contains(text(denied), "production is off limits") {
		t.Fatalf("allow-always ran %q, then %q; want the run, then the deny", text(allowed), text(denied))
	}
	if !containsAll(text(rejectedOnce), "rejected by the user", "use the staging copy") || !rejected.done() || !strings.Contains(text(rejected), "rejected by the user") {
		t.Fatalf("reject-always = %q, then %q; want the rejection with the note, then the rejection", text(rejectedOnce), text(rejected))
	}
}

// TestMiddleware_theAftersOutputIsTheCallsResult: the output the agent
// host's Afters leave, from the tool's, is the call's result.
func TestMiddleware_theAftersOutputIsTheCallsResult(t *testing.T) {
	t.Parallel()
	// Arrange
	var runs atomic.Int32
	h := guarded(t, &runs, func(typ string, inv agenthost.Invocation) (any, *agenthost.Error) {
		if typ == agenthost.TypeBefore {
			return agenthost.Instructions{}, nil
		}
		return agenthost.Output{Output: inv.Output + ", checked"}, nil
	}, "big")

	// Act
	got := text(ran(t, h, state{}, callIn{Tool: call("b1", "big", `{"path":"/a"}`)}))

	// Assert
	if got != "big ran on /a, checked" {
		t.Fatalf("result %q, want the After's output", got)
	}
}

// TestMiddleware_aBeforeOrAnAfterErrorFailsTheCall: an error of a Before,
// or of an After once the tool ran, is the call's failed result.
func TestMiddleware_aBeforeOrAnAfterErrorFailsTheCall(t *testing.T) {
	t.Parallel()
	// Arrange
	var runs atomic.Int32
	h := guarded(t, &runs, func(typ string, inv agenthost.Invocation) (any, *agenthost.Error) {
		switch {
		case typ == agenthost.TypeBefore && inv.Tool == "a":
			return nil, &agenthost.Error{Kind: "failed", Text: "policy store down"}
		case typ == agenthost.TypeBefore:
			return agenthost.Instructions{}, nil
		}
		return nil, &agenthost.Error{Kind: "failed", Text: "redactor down"}
	}, "a", "b")

	// Act
	beforeFailed := text(ran(t, h, state{}, callIn{Tool: call("a1", "a", `{"path":"/a"}`)}))
	afterFailed := text(ran(t, h, state{}, callIn{Tool: call("b1", "b", `{"path":"/b"}`)}))

	// Assert
	if beforeFailed != "a: policy store down" || afterFailed != "b: redactor down" || runs.Load() != 1 {
		t.Fatalf("results %q and %q after %d runs; want each middleware's error, with b's tool run", beforeFailed, afterFailed, runs.Load())
	}
}
