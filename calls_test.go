package tacklr_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
)

// answered is in with answer to the call's next park, for its next run.
func answered(in tacklr.CallIn, answer string) tacklr.CallIn {
	in.Answers = append(slices.Clip(in.Answers), []byte(answer))
	return in
}

// parkType is the interrupt type a parked call waits on.
func parkType(t *testing.T, out tacklr.CallOut) string {
	t.Helper()
	if !out.Parked() {
		t.Fatalf("call %+v did not park", out)
	}
	var p struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(out.Park.Data, &p); err != nil {
		t.Fatal(err)
	}
	return p.Type
}

// run is one run of in on h; a failed run fails the test.
func run(t *testing.T, h *harness, in tacklr.CallIn) tacklr.CallOut {
	t.Helper()
	out, err := h.RunCall(t.Context(), in, newStream(t).out)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// choice is a question of two options.
func choice() *tacklr.UserSelectionInterrupt {
	return &tacklr.UserSelectionInterrupt{Options: []tacklr.UserChoice{{Title: "A"}, {Title: "B"}}}
}

// TestRunCall_aCallThatRunsAgainCommitsItsLastRunsWritesOnce: a call that
// counts, then asks, runs again after the answer; its round commits the
// count of its last run, and the call reads its own write over the
// committed state.
func TestRunCall_aCallThatRunsAgainCommitsItsLastRunsWritesOnce(t *testing.T) {
	t.Parallel()
	count := tacklr.NewTool(tacklr.ToolConfig{Name: "count", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		n, _ := cc.StateGet("n")
		next := 1.0
		if f, ok := n.(float64); ok {
			next = f + 1
		}
		if err := cc.StateSet("n", next); err != nil {
			return "", err
		}
		if _, err := cc.Park(choice()); err != nil {
			return "", err
		}
		mine, _ := cc.StateGet("n")
		kept, _ := cc.StateGet("kept")
		return fmt.Sprint(mine, kept), nil
	}})
	model, _ := scripted(t)
	h := newHarness(t, "writes", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{count}})
	if err := h.Commit(t.Context(), tacklr.CommitIn{State: map[string]any{"kept": true}, Users: []*message.Message{userMsg("go")}}, newStream(t).out); err != nil {
		t.Fatal(err)
	}
	r := round(call("n1", "count", "{}"))
	run(t, h, r.Calls[0].In)
	r.Calls[0].In = answered(r.Calls[0].In, `{"selectionIdx":1}`)
	r.Calls[0].Out = run(t, h, r.Calls[0].In)

	err := h.Commit(t.Context(), tacklr.CommitIn{Round: r}, newStream(t).out)

	if got := r.Calls[0].Out.Text(); err != nil || got != "1 true" || values(t, h)["n"] != 1.0 {
		t.Fatalf("count = %q, committed n = %v (%v); want one count, read back over the committed state", got, values(t, h)["n"], err)
	}
}

// TestRunCall_aHandlerThatAsksTwiceFinishesWithBothAnswers: a tool that
// asks two questions parks on each in turn and finishes with both answers.
func TestRunCall_aHandlerThatAsksTwiceFinishesWithBothAnswers(t *testing.T) {
	t.Parallel()
	twice := tacklr.NewTool(tacklr.ToolConfig{Name: "twice", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		var picked []string
		for range 2 {
			intr, err := cc.Park(choice())
			if err != nil {
				return "", err
			}
			picked = append(picked, intr.(*tacklr.UserSelectionInterrupt).ConfirmedChoice.Title)
		}
		return strings.Join(picked, ","), nil
	}})
	model, _ := scripted(t)
	h := newHarness(t, "twice", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{twice}})
	in := tacklr.CallIn{Tool: call("t1", "twice", "{}")}

	first := run(t, h, in)
	second := run(t, h, answered(in, `{"selectionIdx":1}`))
	done := run(t, h, answered(answered(in, `{"selectionIdx":1}`), `{"selectionIdx":0}`))

	if !first.Parked() || !second.Parked() || done.Text() != "B,A" {
		t.Fatalf("runs = %+v, %+v, then %q; want two parks, then both answers", first, second, done.Text())
	}
}

// TestCommit_aRoundCommitsTheWritesOfItsDoneCallsOnly: a round with a call
// that wrote and parked, committed past it, keeps the done call's writes.
func TestCommit_aRoundCommitsTheWritesOfItsDoneCallsOnly(t *testing.T) {
	t.Parallel()
	set := tacklr.NewTool(tacklr.ToolConfig{Name: "set", Handler: func(_ context.Context, args struct {
		Key string `json:"key"`
		Ask bool   `json:"ask"`
	}, cc *tacklr.CallContext) (string, error) {
		if err := cc.StateSet(args.Key, true); err != nil {
			return "", err
		}
		if args.Ask {
			_, err := cc.Park(choice())
			return "", err
		}
		return "set", nil
	}})
	model, _ := scripted(t)
	h := newHarness(t, "done-only", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{set}})
	prompt(t, h, "go")
	r := round(call("a", "set", `{"key":"asked","ask":true}`), call("b", "set", `{"key":"done"}`))
	for i := range r.Calls {
		r.Calls[i].Out = run(t, h, r.Calls[i].In)
	}

	err := h.Commit(t.Context(), tacklr.CommitIn{Round: r}, newStream(t).out)

	if got := values(t, h); err != nil || len(got) != 1 || got["done"] != true {
		t.Fatalf("committed state = %v (%v); want the done call's write alone", got, err)
	}
}

// TestRunCall_anAllowAlwaysAnswerLandsAtCommit: once the round of a call
// answered allow-always commits, a later call of the tool runs without a
// prompt.
func TestRunCall_anAllowAlwaysAnswerLandsAtCommit(t *testing.T) {
	t.Parallel()
	gate := tacklr.NewTool(tacklr.ToolConfig{Name: "gate", OnCall: []tacklr.OnCallFunc{tacklr.ToolPermissionOnCall}, Handler: func(context.Context) (string, error) { return "gate-ok", nil }})
	model, _ := scripted(t)
	h := newHarness(t, "allow-always", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{gate}})
	prompt(t, h, "go")
	r := round(call("g1", "gate", "{}"))
	r.Calls[0].Out = run(t, h, answered(r.Calls[0].In, `{"optionId":"allow-always"}`))

	err := h.Commit(t.Context(), tacklr.CommitIn{Round: r}, newStream(t).out)

	if again := result(t, h, call("g2", "gate", "{}")); err != nil || again != "gate-ok" {
		t.Fatalf("gate after the commit = %q %v, want it to run without a prompt", again, err)
	}
}

// TestCallContext_aStateValueJSONCannotHoldIsTheToolsError: a state value
// that JSON cannot hold fails the tool, naming the key.
func TestCallContext_aStateValueJSONCannotHoldIsTheToolsError(t *testing.T) {
	t.Parallel()
	keep := tacklr.NewTool(tacklr.ToolConfig{Name: "keep", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		return "kept", cc.StateSet("fn", func() {})
	}})
	model, _ := scripted(t)
	h := newHarness(t, "unkept", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{keep}})

	got := result(t, h, call("c1", "keep", "{}"))

	if !strings.Contains(got, `state "fn"`) {
		t.Fatalf("keep = %q, want the value's key named", got)
	}
}

// TestRunCall_callsOfOneReplyRunAtOnceOnOneHarness: two calls of one reply
// run at the same time on one harness; each sees only its own state writes,
// and both land at commit in call order.
func TestRunCall_callsOfOneReplyRunAtOnceOnOneHarness(t *testing.T) {
	t.Parallel()
	var both sync.WaitGroup
	both.Add(2)
	set := tacklr.NewTool(tacklr.ToolConfig{Name: "set", Handler: func(_ context.Context, args struct {
		Value string `json:"value"`
	}, cc *tacklr.CallContext) (string, error) {
		if err := cc.StateSet("k", args.Value); err != nil {
			return "", err
		}
		both.Done()
		both.Wait()
		seen, _ := cc.StateGet("k")
		return seen.(string), nil
	}})
	model, _ := scripted(t)
	h := newHarness(t, "at-once", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{set}})
	prompt(t, h, "go")
	out := newStream(t).out
	r := round(call("a", "set", `{"value":"a"}`), call("b", "set", `{"value":"b"}`))

	var runs sync.WaitGroup
	errs := make([]error, len(r.Calls))
	for i := range r.Calls {
		runs.Go(func() { r.Calls[i].Out, errs[i] = h.RunCall(t.Context(), r.Calls[i].In, out) })
	}
	runs.Wait()
	commitErr := h.Commit(t.Context(), tacklr.CommitIn{Round: r}, out)

	if err := errors.Join(errs[0], errs[1], commitErr); err != nil {
		t.Fatal(err)
	}
	window, k := h.st.Window, values(t, h)["k"]
	if got := contents(window[len(window)-2:]); !slices.Equal(got, []string{"a", "b"}) || k != "b" {
		t.Fatalf("results %q, committed k = %v; want each call to see only its own write, applied in call order", got, k)
	}
}

// asked is a harness and the input of an ask_user_choice call with args.
func asked(t *testing.T, args string) (*harness, tacklr.CallIn) {
	t.Helper()
	model, _ := scripted(t)
	return newHarness(t, "ask", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}), tacklr.CallIn{Tool: call("q1", "ask_user_choice", args)}
}

// TestAskUserChoice_parksTheCallOnTheQuestion: ask_user_choice parks its
// call on the question for the user, by the call's id.
func TestAskUserChoice_parksTheCallOnTheQuestion(t *testing.T) {
	t.Parallel()
	h, in := asked(t, `{"question":"Which approach?","choices":[{"title":"Fast"},{"title":"Careful"}]}`)

	parked := run(t, h, in)

	if parkType(t, parked) != "user_selection_choice" || !strings.Contains(string(parked.Park.Data), "Which approach?") || parked.Park.InterruptID != "q1" {
		t.Fatalf("park = %+v, want the question for the user", parked.Park)
	}
}

// TestAskUserChoice_aBadQuestionIsTheModelsToCorrect: a question
// ask_user_choice cannot ask is the tool's error, not a park.
func TestAskUserChoice_aBadQuestionIsTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	h, in := asked(t, `{"question":"q","choices":[{"title":"a"}]}`)

	out := run(t, h, in)

	if !strings.Contains(out.Text(), "at least 2 choices") {
		t.Fatalf("ask = %+v, want the bad question named", out)
	}
}

// TestAskUserChoice_theChoiceIsTheCallsResult: the call's run after the
// user's answer has the choice, with its description when it has one, as
// its result.
func TestAskUserChoice_theChoiceIsTheCallsResult(t *testing.T) {
	t.Parallel()
	for answer, want := range map[string]string{
		`{"selectionIdx":0}`: `User selected "Fast"`,
		`{"selectionIdx":1}`: `User selected "Careful" — more tests`,
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()
			h, in := asked(t, `{"question":"Which?","choices":[{"title":"Fast"},{"title":"Careful","description":"more tests"}]}`)

			chosen := run(t, h, answered(in, answer))

			if chosen.Text() != want {
				t.Fatalf("chosen = %q, want %q", chosen.Text(), want)
			}
		})
	}
}

// TestRunCall_anInvalidAnswerFailsTheRun: an answer the park refuses fails
// the run, naming the call.
func TestRunCall_anInvalidAnswerFailsTheRun(t *testing.T) {
	t.Parallel()
	h, in := asked(t, `{"question":"Which?","choices":[{"title":"a"},{"title":"b"}]}`)

	_, err := h.RunCall(t.Context(), answered(in, `{}`), newStream(t).out)

	if !errors.Is(err, tacklr.ErrInvalidPayload) || !strings.Contains(err.Error(), "q1") {
		t.Fatalf("invalid answer = %v, want the run failed naming the call", err)
	}
}

// TestOnCall_permissionParksUntilTheUserAnswers: a permission-gated call
// parks tool_permission; after allow-once the handler runs, and the next
// call of the tool parks again. A tool with two OnCall layers parks on the
// first, then on the second, and runs once. A user's reject-always denies
// the tool; a host grant runs a tool without a park, but the user's
// reject-always still wins over it.
func TestOnCall_permissionParksUntilTheUserAnswers(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	runs := map[string]int{}
	tool := func(name string, onCall ...tacklr.OnCallFunc) *tacklr.Tool {
		return tacklr.NewTool(tacklr.ToolConfig{Name: name, OnCall: onCall, Handler: func(_ context.Context, args struct {
			Path string `json:"path"`
		}) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			runs[name]++
			return name + " ran on " + args.Path, nil
		}})
	}
	skip := func(tacklr.ToolInvocation) tacklr.Interrupt { return nil }
	choose := func(tacklr.ToolInvocation) tacklr.Interrupt { return choice() }
	model, _ := scripted(t)
	opts := tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{
		tool("mutate", skip, tacklr.ToolPermissionOnCall),
		tool("two", tacklr.ToolPermissionOnCall, choose),
		tool("gate", tacklr.ToolPermissionOnCall),
	}}
	h := newHarness(t, "permission", opts)
	prompt(t, h, "go")
	mutate := tacklr.CallIn{Tool: call("m1", "mutate", `{"path":"/a"}`)}
	two := tacklr.CallIn{Tool: call("t1", "two", `{"path":"/b"}`)}

	parked := run(t, h, mutate)
	allowed := run(t, h, answered(mutate, `{"optionId":"allow-once"}`))
	parkedAgain := run(t, h, tacklr.CallIn{Tool: call("m2", "mutate", `{"path":"/a"}`)})
	first := run(t, h, two)
	second := run(t, h, answered(two, `{"optionId":"allow-once"}`))
	both := run(t, h, answered(answered(two, `{"optionId":"allow-once"}`), `{"selectionIdx":1}`))
	r := round(call("g1", "gate", "{}"))
	r.Calls[0].Out = run(t, h, answered(r.Calls[0].In, `{"optionId":"reject-always"}`))
	commitErr := h.Commit(t.Context(), tacklr.CommitIn{Round: r}, newStream(t).out)
	opts.AllowTools = []string{"mutate", "gate"}
	grants := newHarness(t, "permission", opts)
	grants.st = h.st
	granted := run(t, grants, tacklr.CallIn{Tool: call("m3", "mutate", `{"path":"/c"}`)})
	overGrant := run(t, grants, tacklr.CallIn{Tool: call("g2", "gate", "{}")})

	if parkType(t, parked) != "tool_permission" || allowed.Text() != "mutate ran on /a" || parkType(t, parkedAgain) != "tool_permission" {
		t.Fatalf("allow-once = %q, then %+v; want the run, then a new park", allowed.Text(), parkedAgain.Park)
	}
	if parkType(t, first) != "tool_permission" || parkType(t, second) != "user_selection_choice" || both.Text() != "two ran on /b" || runs["two"] != 1 {
		t.Fatalf("two layers = %q after %d runs, want one park per layer, then one run", both.Text(), runs["two"])
	}
	if commitErr != nil || !strings.Contains(r.Calls[0].Out.Text(), "rejected by the user") || granted.Text() != "mutate ran on /c" || !strings.Contains(overGrant.Text(), "rejected by the user") {
		t.Fatalf("reject-always = %q; granted %q; reject-always over a grant %q (%v); want the denial, the grant's run, then the denial", r.Calls[0].Out.Text(), granted.Text(), overGrant.Text(), commitErr)
	}
}
