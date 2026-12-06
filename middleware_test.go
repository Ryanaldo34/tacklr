package tacklr_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/session"
)

// change is a tool with middleware m that counts its runs and says which
// path it ran on.
func change(name string, runs *atomic.Int32, m ...tacklr.Middleware) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{Name: name, DisplayName: "Change {path}", Middleware: m, Handler: func(_ context.Context, args struct {
		Path string `json:"path"`
	}) (string, error) {
		runs.Add(1)
		return name + " ran on " + args.Path, nil
	}})
}

// before is a Middleware whose Before gives each call decide's
// instruction.
func before(decide func(call tacklr.ToolInvocation) tacklr.Instruction) tacklr.Middleware {
	return tacklr.Middleware{Before: func(_ context.Context, call tacklr.ToolInvocation) (tacklr.Instruction, error) {
		return decide(call), nil
	}}
}

// TestMiddleware_anAskParksTheCallBeforeItsToolAndAnAllowRunsItOnce: a
// Before's AskPermission parks the call before its tool runs, with its
// reason; the user's allow-once runs the tool once without Before running
// again, the round keeps the ask's instruction, and the tool's next call
// asks again.
func TestMiddleware_anAskParksTheCallBeforeItsToolAndAnAllowRunsItOnce(t *testing.T) {
	t.Parallel()
	var runs, befores atomic.Int32
	ask := before(func(tacklr.ToolInvocation) tacklr.Instruction {
		befores.Add(1)
		return tacklr.Ask("it writes files")
	})
	model, _ := scripted(t)
	h := newHarness(t, "ask", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{change("mutate", &runs, ask)}})
	prompt(t, h, "go")
	r := round(call("m1", "mutate", `{"path":"/a"}`))
	in := r.Calls[0].In

	parked := run(t, h, in)
	ranWhenParked := runs.Load()
	allowed := answered(in, session.Answer{Option: session.AllowOnce})
	r.Record(in, parked)
	r.Record(allowed, run(t, h, allowed))
	again := run(t, h, tacklr.CallIn{Tool: call("m2", "mutate", `{"path":"/b"}`)})

	want := &session.Ask{CallID: "m1", Permission: &session.PermissionAsk{Tool: "mutate", Title: "Change /a", Reason: "it writes files"}}
	if !reflect.DeepEqual(parked.Ask, want) || ranWhenParked != 0 || parked.Instruction != tacklr.Ask("it writes files") {
		t.Fatalf("parked %+v (instruction %+v) after %d runs, want the ask before the tool ran", parked.Ask, parked.Instruction, ranWhenParked)
	}
	if got := r.Calls[0].Out; got.Text() != "mutate ran on /a" || runs.Load() != 1 || befores.Load() != 2 || got.Instruction != parked.Instruction || again.Ask == nil {
		t.Fatalf("allowed %q (%+v), %d runs, %d befores, then %+v; want one run, Before once per call, and a new ask", got.Text(), got.Instruction, runs.Load(), befores.Load(), again.Ask)
	}
}

// TestMiddleware_theStrongestInstructionWinsWhateverTheOrder: every Before
// of a tool runs: a deny wins over an ask, which wins over a run, in either order;
// a deny is the model's correction without an ask, and the asks' reasons
// join.
func TestMiddleware_theStrongestInstructionWinsWhateverTheOrder(t *testing.T) {
	t.Parallel()
	var runs atomic.Int32
	middleware := []tacklr.Middleware{
		before(func(call tacklr.ToolInvocation) tacklr.Instruction {
			if call.Tool == "rm" {
				return tacklr.Deny("it deletes files")
			}
			return tacklr.Instruction{}
		}),
		before(func(tacklr.ToolInvocation) tacklr.Instruction { return tacklr.Ask("review") }),
		before(func(tacklr.ToolInvocation) tacklr.Instruction { return tacklr.Ask("audit") }),
		before(func(tacklr.ToolInvocation) tacklr.Instruction { return tacklr.Instruction{} }),
	}
	reversed := slices.Clone(middleware)
	slices.Reverse(reversed)
	for _, order := range [][]tacklr.Middleware{middleware, reversed} {
		model, _ := scripted(t)
		h := newHarness(t, "strongest", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{change("rm", &runs, order...), change("ls", &runs, order...)}})

		denied := run(t, h, tacklr.CallIn{Tool: call("r1", "rm", `{"path":"/a"}`)})
		asked := run(t, h, tacklr.CallIn{Tool: call("l1", "ls", `{"path":"/a"}`)})

		if !strings.Contains(denied.Text(), "rm was denied: it deletes files") || denied.Ask != nil || asked.Ask == nil || !containsAll(asked.Ask.Permission.Reason, "review", "audit") || runs.Load() != 0 {
			t.Fatalf("rm = %q (ask %+v), ls asked %+v, %d runs; want rm denied without asking and ls asking for both reasons", denied.Text(), denied.Ask, asked.Ask, runs.Load())
		}
	}
}

// TestMiddleware_theUsersAlwaysAnswersComeFirst: once a round with the
// user's always-answers commits, an allow-always runs the tool's later
// calls its middleware asks for, but a Deny still wins; a reject-always
// rejects them without asking, with the user's note.
func TestMiddleware_theUsersAlwaysAnswersComeFirst(t *testing.T) {
	t.Parallel()
	var runs atomic.Int32
	noProd := before(func(call tacklr.ToolInvocation) tacklr.Instruction {
		if strings.Contains(call.Arguments, "/prod") {
			return tacklr.Deny("production is off limits")
		}
		return tacklr.Instruction{}
	})
	model, _ := scripted(t)
	h := newHarness(t, "always", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{change("mutate", &runs, tacklr.AskPermission, noProd), change("gate", &runs, tacklr.AskPermission)}})
	prompt(t, h, "go")
	r := round(call("m1", "mutate", `{"path":"/a"}`), call("g1", "gate", `{"path":"/a"}`))
	r.Calls[0].Out = run(t, h, answered(r.Calls[0].In, session.Answer{Option: session.AllowAlways}))
	r.Calls[1].Out = run(t, h, answered(r.Calls[1].In, session.Answer{Option: session.RejectAlways, Text: "use the staging copy"}))
	if err := h.Commit(t.Context(), tacklr.CommitIn{Round: r}, newStream(t).out); err != nil {
		t.Fatal(err)
	}

	allowed := run(t, h, tacklr.CallIn{Tool: call("m2", "mutate", `{"path":"/b"}`)})
	denied := run(t, h, tacklr.CallIn{Tool: call("m3", "mutate", `{"path":"/prod"}`)})
	rejected := run(t, h, tacklr.CallIn{Tool: call("g2", "gate", `{"path":"/b"}`)})

	if allowed.Text() != "mutate ran on /b" || !strings.Contains(denied.Text(), "production is off limits") {
		t.Fatalf("allow-always ran %q, then %q; want the run, then the deny", allowed.Text(), denied.Text())
	}
	if !containsAll(r.Calls[1].Out.Text(), "rejected by the user", "use the staging copy") || !strings.Contains(rejected.Text(), "rejected by the user") || rejected.Ask != nil {
		t.Fatalf("reject-always = %q, then %q (ask %+v); want the rejection with the note, then one without asking", r.Calls[1].Out.Text(), rejected.Text(), rejected.Ask)
	}
}

// TestMiddleware_eachAfterRewritesTheResultTheRoundCommits: the Afters run
// in list order on the tool's output, each on the previous one's result,
// and the last one's output and effect are the call's.
func TestMiddleware_eachAfterRewritesTheResultTheRoundCommits(t *testing.T) {
	t.Parallel()
	cut := tacklr.Middleware{After: func(_ context.Context, _ tacklr.ToolInvocation, res tacklr.ToolOutcome) (tacklr.ToolOutcome, error) {
		res.Output = res.Output[:4]
		return res, nil
	}}
	handoff := tacklr.Middleware{After: func(_ context.Context, call tacklr.ToolInvocation, res tacklr.ToolOutcome) (tacklr.ToolOutcome, error) {
		res.Output += " from " + call.Tool
		res.Effect = tacklr.EffectHandoff
		return res, nil
	}}
	big := tacklr.NewTool(tacklr.ToolConfig{Name: "big", Middleware: []tacklr.Middleware{cut, handoff}, Handler: func(context.Context) (string, error) { return "very long output", nil }})
	model, _ := scripted(t, []testkit.Chunk{testkit.Text("the handoff")})
	h := newHarness(t, "after", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{big}})
	prompt(t, h, "goal")

	r, err := runRound(t, h, call("b1", "big", "{}"))

	if err != nil || r.Calls[0].Out.Text() != "very from big" || !slices.Equal(contents(h.st.Window), []string{"goal", "the handoff"}) {
		t.Fatalf("result %q %v, window %q; want the cut output with its tool named, then the handoff", r.Calls[0].Out.Text(), err, contents(h.st.Window))
	}
}

// TestMiddleware_aBeforeOrAnAfterErrorFailsTheCall: an error of a Before,
// or of an After once the tool ran, is the call's failed result.
func TestMiddleware_aBeforeOrAnAfterErrorFailsTheCall(t *testing.T) {
	t.Parallel()
	var runs atomic.Int32
	failing := tacklr.Middleware{
		Before: func(_ context.Context, call tacklr.ToolInvocation) (tacklr.Instruction, error) {
			if call.Tool == "a" {
				return tacklr.Instruction{}, errors.New("policy store down")
			}
			return tacklr.Instruction{}, nil
		},
		After: func(context.Context, tacklr.ToolInvocation, tacklr.ToolOutcome) (tacklr.ToolOutcome, error) {
			return tacklr.ToolOutcome{}, errors.New("redactor down")
		},
	}
	model, _ := scripted(t)
	h := newHarness(t, "failing", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{change("a", &runs, failing), change("b", &runs, failing)}})

	beforeFailed := result(t, h, call("a1", "a", `{"path":"/a"}`))
	afterFailed := result(t, h, call("b1", "b", `{"path":"/b"}`))

	if beforeFailed != "policy store down" || afterFailed != "redactor down" || runs.Load() != 1 {
		t.Fatalf("results %q and %q after %d runs; want each middleware's error, with b's tool run", beforeFailed, afterFailed, runs.Load())
	}
}

// TestAskPermissionUnlessAutoApprove: AskPermission asks before each
// call, and UnlessAutoApprove runs every call while the session's
// auto-approve is on.
func TestAskPermissionUnlessAutoApprove(t *testing.T) {
	t.Parallel()
	ask, runs := tacklr.Ask(""), tacklr.Instruction{}
	for name, c := range map[string]struct {
		m    tacklr.Middleware
		call tacklr.ToolInvocation
		want tacklr.Instruction
	}{
		"AskPermission":                 {tacklr.AskPermission, tacklr.ToolInvocation{Tool: "deploy"}, ask},
		"UnlessAutoApprove with it off": {tacklr.UnlessAutoApprove(tacklr.AskPermission), tacklr.ToolInvocation{Tool: "deploy"}, ask},
		"UnlessAutoApprove with it on":  {tacklr.UnlessAutoApprove(tacklr.AskPermission), tacklr.ToolInvocation{Tool: "deploy", AutoApprove: true}, runs},
	} {
		got, err := c.m.Before(t.Context(), c.call)

		if err != nil || got != c.want {
			t.Errorf("%s = %+v %v, want %+v", name, got, err, c.want)
		}
	}
}

// TestTool_withAttachesMiddlewareToACopy: With gives a tool another
// package built middleware of the host's: the copy asks before it runs,
// and the tool it copied runs as it did.
func TestTool_withAttachesMiddlewareToACopy(t *testing.T) {
	t.Parallel()
	var runs atomic.Int32
	plain := change("mutate", &runs)
	asking := plain.With(tacklr.AskPermission)
	model, _ := scripted(t)
	opts := func(tool *tacklr.Tool) tacklr.AgentOptions {
		return tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{tool}}
	}

	asked := run(t, newHarness(t, "with", opts(asking)), tacklr.CallIn{Tool: call("m1", "mutate", `{"path":"/a"}`)})
	ran := result(t, newHarness(t, "plain", opts(plain)), call("m2", "mutate", `{"path":"/b"}`))

	if asked.Ask == nil || ran != "mutate ran on /b" {
		t.Fatalf("copy asked %+v, original ran %q; want the copy asking and the original running", asked.Ask, ran)
	}
}
