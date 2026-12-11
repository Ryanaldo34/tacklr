package tacklr

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
)

// engineSide is the engine's end of a stream an agent host serves with
// serve until the test ends.
func engineSide(t *testing.T, serve func(s *hostStream)) (io.WriteCloser, io.Reader) {
	t.Helper()
	toHost, fromEngine := io.Pipe()
	toEngine, fromHost := io.Pipe()
	served := make(chan struct{})
	go func() {
		defer close(served)
		defer fromHost.Close()
		serve(&hostStream{send: fromHost, body: toHost})
	}()
	t.Cleanup(func() {
		_ = fromEngine.Close()
		<-served
	})
	return fromEngine, toEngine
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
	if opened, err := agenthost.Read(r); err != nil || opened.Type != agenthost.TypeOpened {
		t.Fatalf("open answered %+v %v; want opened", opened, err)
	}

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
	if opened, err := agenthost.Read(r); err != nil || opened.Type != agenthost.TypeOpened {
		t.Fatalf("open answered %+v %v; want opened", opened, err)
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
