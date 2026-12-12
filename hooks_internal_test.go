package tacklr

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/credstest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
)

// engineSide is the engine's end of a stream an agent host serves with
// serve until the test ends.
func engineSide(t *testing.T, serve func(s *hostStream)) (*frame.Writer, *frame.Reader) {
	t.Helper()
	toHost, fromEngine := io.Pipe()
	toEngine, fromHost := io.Pipe()
	served := make(chan struct{})
	go func() {
		defer close(served)
		defer fromHost.Close()
		serve(newHostStream(fromHost, toHost))
	}()
	t.Cleanup(func() {
		_ = fromEngine.Close()
		<-served
	})
	return agenthost.NewWriter(fromEngine), agenthost.NewReader(toEngine)
}

// endOf runs a call of tool with args, with creds, on an engine side
// that gives each frame the agent host sends before the call's end to
// engine, and answers each request with what engine returns; it answers
// the end with no job to start, and is the end.
func endOf(t *testing.T, tool *Tool, args string, creds credential.Credentials, engine func(e agenthost.Envelope) (any, *agenthost.Error)) agenthost.End {
	t.Helper()
	w, r := engineSide(t, func(s *hostStream) {
		serveCall(t.Context(), map[string]*Tool{tool.Name(): tool}, creds, s)
	})
	_ = agenthost.Write(w, agenthost.New(agenthost.TypeOpen, nil, agenthost.Open{Call: agenthost.Call{ID: "c1", Tool: tool.Name(), Arguments: args}}))
	for {
		e, err := agenthost.Read(r)
		if err != nil {
			t.Fatalf("the call stream ended before the call: %v", err)
		}
		var end agenthost.End
		if e.Type == agenthost.TypeEnd && e.Decode(&end) == nil {
			res := agenthost.New(agenthost.TypeResult, nil, agenthost.Logged{})
			res.Re = e.ID
			_ = agenthost.Write(w, res)
			return end
		}
		body, failed := engine(e)
		if e.ID == 0 {
			continue
		}
		res := agenthost.New(agenthost.TypeResult, nil, body)
		if failed != nil {
			res = agenthost.New(agenthost.TypeError, nil, failed)
		}
		res.Re, res.Job = e.ID, e.Job
		_ = agenthost.Write(w, res)
	}
}

// TestAStreamThatDoesNotStartWithItsFrameIsAViolation: a call stream must
// start with open and a middleware stream with before or after; any other
// first frame is answered with a violation.
func TestAStreamThatDoesNotStartWithItsFrameIsAViolation(t *testing.T) {
	t.Parallel()
	serves := map[string]func(s *hostStream){
		"call":       func(s *hostStream) { serveCall(t.Context(), nil, nil, s) },
		"middleware": func(s *hostStream) { serveMiddleware(t.Context(), nil, s) },
	}
	for name, serve := range serves {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			w, r := engineSide(t, serve)

			// Act
			_ = agenthost.Write(w, agenthost.New("teleport", nil, struct{}{}))
			got, err := agenthost.Read(r)

			// Assert
			if err != nil || got.Type != agenthost.TypeViolation {
				t.Fatalf("a stream that starts with teleport answered %+v %v; want a violation", got, err)
			}
		})
	}
}

// TestACallStreamCancelsItsRunOnAFrameItCannotTake: a frame a call cannot
// take cancels its run and is answered with a violation.
func TestACallStreamCancelsItsRunOnAFrameItCannotTake(t *testing.T) {
	t.Parallel()
	// Arrange
	cancelled := make(chan error, 1)
	wait := NewTool(ToolConfig{Name: "wait", Handler: func(ctx context.Context) (string, error) {
		<-ctx.Done()
		cancelled <- ctx.Err()
		return "", ctx.Err()
	}})
	w, r := engineSide(t, func(s *hostStream) { serveCall(t.Context(), map[string]*Tool{"wait": wait}, nil, s) })
	_ = agenthost.Write(w, agenthost.New(agenthost.TypeOpen, nil, agenthost.Open{Call: agenthost.Call{ID: "c1", Tool: "wait", Arguments: "{}"}}))

	// Act
	_ = agenthost.Write(w, agenthost.New("teleport", nil, struct{}{}))
	runErr := <-cancelled
	answer, err := agenthost.Read(r)

	// Assert
	if !errors.Is(runErr, context.Canceled) || err != nil || answer.Type != agenthost.TypeViolation {
		t.Fatalf("the run ended with %v and the call answered %+v %v; want it cancelled and a violation", runErr, answer, err)
	}
}

// TestAQueuedJobStopsOnJobCancelSentWithItsStart: job.cancel stops a job
// however soon after logged starts it, and a start of a job the call did
// not queue is answered with a violation.
func TestAQueuedJobStopsOnJobCancelSentWithItsStart(t *testing.T) {
	t.Parallel()
	// Arrange
	stopped := make(chan error, 1)
	queue := NewTool(ToolConfig{Name: "queue", Handler: func(_ context.Context, cc *CallContext) (string, error) {
		_, err := cc.Queue("j", func(ctx context.Context, _ *JobContext) (string, error) {
			<-ctx.Done()
			stopped <- ctx.Err()
			return "", ctx.Err()
		})
		return "queued", err
	}})
	w, r := engineSide(t, func(s *hostStream) { serveCall(t.Context(), map[string]*Tool{"queue": queue}, nil, s) })
	_ = agenthost.Write(w, agenthost.New(agenthost.TypeOpen, nil, agenthost.Open{Call: agenthost.Call{ID: "c1", Tool: "queue", Arguments: "{}"}}))
	answer := func(typ string, body any) {
		req, err := agenthost.Read(r)
		if err != nil || req.Type != typ {
			t.Fatalf("the agent host sent %+v %v; want %s", req, err, typ)
		}
		res := agenthost.New(agenthost.TypeResult, nil, body)
		res.Re = req.ID
		_ = agenthost.Write(w, res)
	}
	answer(agenthost.TypeJobQueue, agenthost.Queued{ID: "j1"})

	// Act
	answer(agenthost.TypeEnd, agenthost.Logged{Start: []string{"j", "ghost"}})
	cancel := agenthost.New(agenthost.TypeJobCancel, nil, struct{}{})
	cancel.Job = "j"
	_ = agenthost.Write(w, cancel)
	violation, err := agenthost.Read(r)
	jobErr := <-stopped

	// Assert
	if !errors.Is(jobErr, context.Canceled) || err != nil || violation.Type != agenthost.TypeViolation {
		t.Fatalf("the job ended with %v and the ghost start was answered %+v %v; want it cancelled and a violation", jobErr, violation, err)
	}
}

type shapeArgs struct {
	Name string `json:"name" desc:"The name"`
	Age  int    `json:"age" desc:"The age"`
}

// TestACallRunsAHandlerOfEachShape: a tool's output is a string as it is,
// any other value as JSON; its arguments decode into its struct or a
// pointer to one, with or without a context before them. Arguments that
// do not decode, a result that does not encode, a handler error, and a
// result, hook request or update larger than the link takes each end the
// call with an error.
func TestACallRunsAHandlerOfEachShape(t *testing.T) {
	t.Parallel()
	huge := strings.Repeat("x", agenthost.MaxMessage)
	cases := map[string]struct {
		handler     any
		args        string
		output, err string
	}{
		"a string with a context":                   {func(context.Context) (string, error) { return "hello", nil }, "{}", "hello", ""},
		"no parameter":                              {func() (string, error) { return "plain", nil }, "{}", "plain", ""},
		"arguments alone":                           {func(a shapeArgs) (string, error) { return a.Name, nil }, `{"name":"solo"}`, "solo", ""},
		"a number":                                  {func(context.Context) (int, error) { return 42, nil }, "{}", "42", ""},
		"a context and arguments":                   {func(_ context.Context, a shapeArgs) (string, error) { return fmt.Sprintf("%s %d", a.Name, a.Age), nil }, `{"name":"test","age":10}`, "test 10", ""},
		"a pointer to arguments":                    {func(_ context.Context, a *shapeArgs) (string, error) { return a.Name, nil }, `{"name":"x"}`, "x", ""},
		"arguments that do not fit":                 {func(_ context.Context, a shapeArgs) (string, error) { return a.Name, nil }, `{bad`, "", "the arguments do not fit the tool's schema"},
		"a result that is not JSON":                 {func(context.Context) (chan int, error) { return make(chan int), nil }, "{}", "", "the result cannot be encoded as JSON"},
		"a handler that fails":                      {func(context.Context, shapeArgs) (string, error) { return "", errors.New("boom") }, `{"name":"x","age":1}`, "", "boom"},
		"a result larger than the link takes":       {func(context.Context) (string, error) { return huge, nil }, "{}", "", frame.ErrTooLarge.Error()},
		"a hook request larger than the link takes": {func(_ context.Context, cc *CallContext) (string, error) { return "", cc.StateSet("k", huge) }, "{}", "", frame.ErrTooLarge.Error()},
		"an update larger than the link takes": {func(_ context.Context, cc *CallContext) (string, error) {
			cc.EmitUpdate(huge)
			return "sent", nil
		}, "{}", "", frame.ErrTooLarge.Error()},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tool := NewTool(ToolConfig{Name: "t", Handler: tc.handler})

			end := endOf(t, tool, tc.args, nil, func(agenthost.Envelope) (any, *agenthost.Error) { return struct{}{}, nil })

			if end.Output != tc.output || tc.err == "" && end.Error != nil || tc.err != "" && (end.Error == nil || !strings.Contains(end.Error.Text, tc.err)) {
				t.Fatalf("the call ended %+v %+v; want output %q, error %q", end, end.Error, tc.output, tc.err)
			}
		})
	}
}

// TestACallsSideEffectsReadTheCredentialsOfItsSessionsRoot: a call of a
// specialist's session reads the user's credentials of the root of its
// tree.
func TestACallsSideEffectsReadTheCredentialsOfItsSessionsRoot(t *testing.T) {
	t.Parallel()
	// Arrange
	creds := credstest.New(credential.Credential{Name: "crm", Token: "tok"})
	whoami := NewTool(ToolConfig{Name: "whoami", Handler: func(_ context.Context, cc *CallContext) (string, error) {
		return SideEffect(cc, "whoami", Retry{}, func(ctx context.Context, at Attempt) (string, error) {
			c, err := at.Credential(ctx, "crm")
			return c.Token, err
		})
	}})
	w, r := engineSide(t, func(s *hostStream) { serveCall(t.Context(), map[string]*Tool{"whoami": whoami}, creds, s) })
	_ = agenthost.Write(w, agenthost.New(agenthost.TypeOpen, nil, agenthost.Open{Session: agenthost.Session{ID: "child", Root: "root"}, Call: agenthost.Call{ID: "w1", Tool: "whoami", Arguments: "{}"}}))
	answer := func(body any) agenthost.Envelope {
		req, _ := agenthost.Read(r)
		res := agenthost.New(agenthost.TypeResult, nil, body)
		res.Re = req.ID
		_ = agenthost.Write(w, res)
		return req
	}

	// Act
	answer(agenthost.EffectStart{Go: &agenthost.Go{StableKey: "child/w1/whoami"}})
	answer(struct{}{})
	var end agenthost.End
	_ = answer(agenthost.Logged{}).Decode(&end)

	// Assert
	if end.Output != "tok" || !slices.Equal(creds.Calls(), []credstest.Call{{Op: "get", Session: "root", Name: "crm"}}) {
		t.Fatalf("the call ended %+v after the credential calls %+v; want the root's crm read", end, creds.Calls())
	}
}
