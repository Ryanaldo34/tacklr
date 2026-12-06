package tacklr_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

type basicArgs struct {
	Name string `json:"name" desc:"The name"`
	Age  int    `json:"age" desc:"The age"`
}

// TestNewTool_runsAHandlerOfEachShape: a tool's result is a string as it
// is, any other value as JSON; its arguments decode into its struct or a
// pointer to one, with or without a context before them. Arguments that
// do not decode, a result that does not encode, a handler error, a
// handler past the tool's timeout, and the end of the step's context are
// each the call's result, named by its tool.
func TestNewTool_runsAHandlerOfEachShape(t *testing.T) {
	t.Parallel()
	waits := func(ctx context.Context) (string, error) { <-ctx.Done(); return "", ctx.Err() }
	r := runner(t,
		tacklr.NewTool(tacklr.ToolConfig{Name: "text", Handler: func(context.Context) (string, error) { return "hello", nil }}),
		tacklr.NewTool(tacklr.ToolConfig{Name: "bare", Handler: func() (string, error) { return "plain", nil }}),
		tacklr.NewTool(tacklr.ToolConfig{Name: "argsOnly", Handler: func(a basicArgs) (string, error) { return a.Name, nil }}),
		tacklr.NewTool(tacklr.ToolConfig{Name: "number", Handler: func(context.Context) (int, error) { return 42, nil }}),
		tacklr.NewTool(tacklr.ToolConfig{Name: "args", Handler: func(_ context.Context, a basicArgs) (string, error) { return fmt.Sprintf("%s %d", a.Name, a.Age), nil }}),
		tacklr.NewTool(tacklr.ToolConfig{Name: "pointer", Handler: func(_ context.Context, a *basicArgs) (string, error) { return a.Name, nil }}),
		tacklr.NewTool(tacklr.ToolConfig{Name: "channel", Handler: func(context.Context) (chan int, error) { return make(chan int), nil }}),
		tacklr.NewTool(tacklr.ToolConfig{Name: "fails", Handler: func(context.Context, basicArgs) (string, error) { return "", errors.New("boom") }}),
		tacklr.NewTool(tacklr.ToolConfig{Name: "slow", Timeout: time.Millisecond, Handler: waits}),
		tacklr.NewTool(tacklr.ToolConfig{Name: "waits", Handler: waits}),
	)
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	cases := []struct {
		ctx              context.Context
		name, args, want string
	}{
		{t.Context(), "text", "", "hello"},
		{t.Context(), "bare", "", "plain"},
		{t.Context(), "argsOnly", `{"name":"solo"}`, "solo"},
		{t.Context(), "number", "", "42"},
		{t.Context(), "args", `{"name":"test","age":10}`, "test 10"},
		{t.Context(), "pointer", `{"name":"x"}`, "x"},
		{t.Context(), "args", `{"name":123}`, "args: the arguments do not fit the tool's schema"},
		{t.Context(), "args", `{bad`, "args: the arguments do not fit the tool's schema"},
		{t.Context(), "channel", "", "channel: the result cannot be encoded as JSON"},
		{t.Context(), "fails", `{"name":"x","age":1}`, "fails: boom"},
		{t.Context(), "slow", "", "slow: timed out after 1ms"},
		{ended, "waits", "", "waits: context canceled"},
	}
	for _, tc := range cases {
		out, _, err := r.RunCall(tc.ctx, tacklr.State{}, nil, tacklr.CallIn{Tool: call("c", tc.name, tc.args)}, tacklr.Effects{}, func(session.Event) {})
		if err != nil || !out.Done() || !strings.Contains(text(out), tc.want) {
			t.Errorf("%s(%s) = %q %v, want %q", tc.name, tc.args, text(out), err, tc.want)
		}
	}
}

// TestNewTool_panicsOnAnInvalidConfig: a tool without a name, a handler of
// the wrong shape is a programming error.
func TestNewTool_panicsOnAnInvalidConfig(t *testing.T) {
	t.Parallel()
	ok := func(context.Context) (string, error) { return "", nil }
	for name, tc := range map[string]struct {
		cfg  tacklr.ToolConfig
		want string
	}{
		"no name":                       {tacklr.ToolConfig{Handler: ok}, "name is required"},
		"not a function":                {tacklr.ToolConfig{Name: "t", Handler: "not a func"}, "must be a function"},
		"one result":                    {tacklr.ToolConfig{Name: "t", Handler: func() string { return "" }}, "must return"},
		"a second result not an error":  {tacklr.ToolConfig{Name: "t", Handler: func() (string, string) { return "", "" }}, "must return"},
		"arguments not a struct":        {tacklr.ToolConfig{Name: "t", Handler: func(context.Context, string) (string, error) { return "", nil }}, "must be a struct"},
		"too many parameters":           {tacklr.ToolConfig{Name: "t", Handler: func(context.Context, basicArgs, basicArgs, basicArgs) (string, error) { return "", nil }}, "too many parameters"},
		"a parameter not a CallContext": {tacklr.ToolConfig{Name: "t", Handler: func(context.Context, basicArgs, string) (string, error) { return "", nil }}, "want *CallContext"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			defer func() {
				if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), tc.want) {
					t.Fatalf("panic = %v, want %q", r, tc.want)
				}
			}()
			tacklr.NewTool(tc.cfg)
		})
	}
}

// TestCorrection_isTheModelsToCorrect: a correction is ErrCorrection and
// its cause, with its own text or the cause's; a correction of a
// correction is the first.
func TestCorrection_isTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	missing, readOnly := errors.New("not found"), errors.New("read only")

	fromCause := tacklr.Correction(missing, "")
	first := tacklr.Correctionf(readOnly, "write %s, not plain text", "HTML")
	again := tacklr.Correction(first, "other")

	if !errors.Is(fromCause, tacklr.ErrCorrection) || !errors.Is(fromCause, missing) || fromCause.Error() != "not found" {
		t.Fatalf("from its cause = %q", fromCause)
	}
	if again.Error() != "write HTML, not plain text" || !errors.Is(again, readOnly) {
		t.Fatalf("already a correction = %v", again)
	}
}

// TestRunCall_aToolsOutcomeIsItsCallsResult: a tool's failure and a tool
// that is not registered are each the call's result, named by the call's
// tool; a tool that ended with the user's credentials expired fails its
// run with them, and has no outcome. A tool's progress updates name the
// call.
func TestRunCall_aToolsOutcomeIsItsCallsResult(t *testing.T) {
	t.Parallel()
	r := runner(t,
		tacklr.NewTool(tacklr.ToolConfig{Name: "boom", Handler: func(context.Context) (string, error) {
			return "", fmt.Errorf("the search provider failed: %w", tacklr.ErrFailed)
		}}),
		tacklr.NewTool(tacklr.ToolConfig{Name: "expired", Handler: func(context.Context) (string, error) {
			return "", fmt.Errorf("read report.txt: %w", &mount.Expired{Credentials: []string{"drive"}})
		}}),
		tacklr.NewTool(tacklr.ToolConfig{Name: "progress", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
			cc.EmitUpdate("half way")
			return "done", nil
		}}),
	)
	updates := newStream(t)

	_, _, progressErr := r.RunCall(t.Context(), tacklr.State{}, nil, tacklr.CallIn{Tool: call("p1", "progress", "{}")}, tacklr.Effects{}, updates.out)
	failed := run(t, r, tacklr.State{}, tacklr.CallIn{Tool: call("b1", "boom", "{}")})
	missing := run(t, r, tacklr.State{}, tacklr.CallIn{Tool: message.ToolCall{ID: "x1", Name: "missing", Namespace: "ns"}})
	_, _, expiredErr := r.RunCall(t.Context(), tacklr.State{}, nil, tacklr.CallIn{Tool: call("e1", "expired", "{}")}, tacklr.Effects{}, func(session.Event) {})

	if evs := updates.events(); progressErr != nil || len(evs) != 2 || evs[0].Type != session.EventToolUpdate || evs[0].Content != "half way" || evs[0].MessageID != "p1" ||
		evs[1].Type != session.EventToolResult || evs[1].Content != "done" || evs[1].ToolCalls[0].Failed {
		t.Fatalf("events = %+v (%v), want the update named by the call, then the result", evs, progressErr)
	}
	if text(failed) != "boom: the search provider failed: failed" || !strings.HasPrefix(text(missing), "ns__missing: not found. That is not a registered tool") {
		t.Fatalf("results %q and %q, want the failure and the unknown tool named by their tool", text(failed), text(missing))
	}
	if exp, ok := errors.AsType[*mount.Expired](expiredErr); !ok || !errors.Is(expiredErr, tacklr.ErrAuthExpired) || exp.Credentials[0] != "drive" {
		t.Fatalf("expired = %v, want the expired credentials", expiredErr)
	}
}
