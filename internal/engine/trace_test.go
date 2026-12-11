package engine_test

import (
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// recorded holds every span the tests end, through the standard SDK
// provider and the W3C propagator a host installs, which are set once,
// before they run.
var recorded = tracetest.NewSpanRecorder()

// logs holds every record the tests log through the default logger, which
// TestMain sets once, as text.
var logs = &logbook{}

// logbook is a log's text, and the waits for a line that holds a text.
type logbook struct {
	mu    sync.Mutex
	text  strings.Builder
	waits map[string]chan struct{}
}

// Write adds a record's line, and ends the waits for a text it holds.
func (l *logbook) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.text.Write(p)
	for text, seen := range l.waits {
		if strings.Contains(string(p), text) {
			close(seen)
			delete(l.waits, text)
		}
	}
	return len(p), nil
}

// logged is closed once a line that holds text is logged.
func (l *logbook) logged(text string) <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	seen := make(chan struct{})
	if strings.Contains(l.text.String(), text) {
		close(seen)
		return seen
	}
	if l.waits == nil {
		l.waits = map[string]chan struct{}{}
	}
	if w, ok := l.waits[text]; ok {
		return w
	}
	l.waits[text] = seen
	return seen
}

// String is everything logged.
func (l *logbook) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.MultiWriter(os.Stderr, logs), nil)))
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorded)))
	sandboxtest.Main(m)
}

// TestEngine_aTurnIsOneTraceThroughEverySystemItTouches: one prompt is one
// trace from the span of the caller's prompt request to the answer: the
// turn and its resume, which links the caller's resume request; each model
// request and tool call; the MCP server the tool reached, in its call's
// span, which got the trace; the specialist's turn in its own session; and the ledger's
// Postgres statements. Every span's parent is a span of the trace.
func TestEngine_aTurnIsOneTraceThroughEverySystemItTouches(t *testing.T) {
	t.Parallel()
	// Arrange
	deploy := tacklr.NewTool(tacklr.ToolConfig{
		Name: "deploy", Middleware: []tacklr.Middleware{tacklr.AskPermission},
		Handler: func(context.Context) (string, error) { return "deployed", nil },
	})
	lookup := tacklr.NewTool(tacklr.ToolConfig{
		Name: "lookup", Handler: func(context.Context) (string, error) { return "42", nil },
	})
	call := func(ch chan<- openaitest.Chunk, tc message.ToolCall) {
		ch <- openaitest.Calls(tc)
	}
	say := func(ch chan<- openaitest.Chunk, text string) {
		ch <- openaitest.Text(text)
	}
	model := openaitest.URL(t, func(_ context.Context, msgs []*message.Message, _ []string, ch chan<- openaitest.Chunk) {
		last := msgs[len(msgs)-1]
		switch {
		case last.Role == message.RoleUser && strings.Contains(last.Content, "look it up"):
			call(ch, message.ToolCall{ID: "c-lookup", Name: "lookup", Arguments: `{}`})
		case last.Role == message.RoleUser:
			call(ch, message.ToolCall{ID: "c-deploy", Name: "deploy", Arguments: `{}`})
		case last.Content == "deployed":
			call(ch, message.ToolCall{ID: "c-search", Name: "search", Namespace: "kb", Arguments: `{}`})
		case last.Content == "found":
			call(ch, message.ToolCall{ID: "c-spawn", Name: "spawn_specialist", Arguments: `{"specialist":"researcher","task_description_and_context":"look it up","block":true}`})
		case last.Content == "42":
			say(ch, "the answer is 42")
		default:
			say(ch, "all done")
		}
	})
	ledger, _, _ := pgLedger(t)
	host := researching([]string{"deploy"}, []string{"lookup"}, deploy, lookup)
	host.Agents[0].Name = "releases"
	sessions, _ := hostedWith(t, engine.Config{Ledger: ledger}, model, host)
	ctx := t.Context()
	mcpTraces := make(chan trace.TraceID, 64)
	mcpURL := mcpServer(t, func(r *http.Request, _ []byte) {
		if sc := trace.SpanContextFromContext(telemetry.FromHeaders(r.Context(), r.Header)); sc.IsValid() {
			select {
			case mcpTraces <- sc.TraceID():
			default:
			}
		}
	})
	id, err := sessions.CreateSession(ctx, session.Create{MCPServers: []session.MCPServer{{Type: session.MCPHTTP, Name: "kb", URL: mcpURL}}})
	if err != nil {
		t.Fatal(err)
	}
	head, err := sessions.Head(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := sessions.Subscribe(ctx, id, head)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	var traceID trace.TraceID
	var callerSpan trace.SpanID
	_, _ = rand.Read(traceID[:])
	_, _ = rand.Read(callerSpan[:])
	caller := trace.ContextWithRemoteSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: callerSpan, TraceFlags: trace.FlagsSampled, Remote: true}))

	// Act
	promptCtx, promptSpan := telemetry.Tracer().Start(caller, "prompt request")
	if err := sessions.Prompt(promptCtx, id, session.Prompt{Text: "ship it"}); err != nil {
		t.Fatal(err)
	}
	promptSpan.End()
	asked := next(t, sub, session.EventAsk)
	resumeCtx, resumeSpan := telemetry.Tracer().Start(caller, "resume request")
	if err := sessions.Resume(resumeCtx, id, session.Resume{CallID: asked.Ask.CallID, Answer: session.Answer{Option: session.AllowOnce}}); err != nil {
		t.Fatal(err)
	}
	resumeSpan.End()
	end := next(t, sub, session.EventComplete)
	var spans []sdktrace.ReadOnlySpan
	for _, s := range recorded.Ended() {
		if s.SpanContext().TraceID() == traceID {
			spans = append(spans, s)
		}
	}

	// Assert
	if end.Type != session.EventComplete {
		t.Fatalf("the turn ended with %v, want complete", end.Type)
	}
	names := map[string]int{}
	ids := map[trace.SpanID]sdktrace.ReadOnlySpan{}
	for _, s := range spans {
		names[s.Name()]++
		ids[s.SpanContext().SpanID()] = s
		if strings.HasPrefix(s.Name(), telemetry.OperationChat+" ") {
			names[telemetry.OperationChat]++
		}
	}
	for _, want := range []string{"prompt request", "invoke_agent releases", telemetry.OperationChat, "execute_tool deploy", "execute_tool search", "tools/call search", "execute_tool spawn_specialist", "invoke_agent researcher", "execute_tool lookup"} {
		if names[want] == 0 {
			t.Errorf("no %q span in the turn's trace; it has %v", want, names)
		}
	}
	if names["invoke_agent releases"] < 2 {
		t.Errorf("turn spans = %d, want the prompt's and the resume's", names["invoke_agent releases"])
	}
	for _, s := range spans {
		if p := s.Parent().SpanID(); p != callerSpan && ids[p] == nil {
			t.Errorf("span %q has parent %s, which is not in the trace", s.Name(), p)
		}
	}
	asking := slices.ContainsFunc(spans, func(s sdktrace.ReadOnlySpan) bool {
		return s.Name() == "execute_tool deploy" && slices.Contains(s.Attributes(), attribute.String(telemetry.AttrToolInstruction, "ask"))
	})
	if !asking {
		t.Errorf("no deploy span records the ask its middleware gave")
	}
	resumed := slices.ContainsFunc(spans, func(s sdktrace.ReadOnlySpan) bool {
		return s.Name() == "invoke_agent releases" && len(s.Links()) == 1 && s.Links()[0].SpanContext.SpanID() == resumeSpan.SpanContext().SpanID()
	})
	if !resumed {
		t.Errorf("no resumed turn links the caller's resume request")
	}
	if !gotTrace(mcpTraces, traceID) {
		t.Errorf("the MCP server got no request in the turn's trace %s", traceID)
	}
	database := slices.ContainsFunc(spans, func(s sdktrace.ReadOnlySpan) bool {
		return slices.ContainsFunc(s.Attributes(), func(kv attribute.KeyValue) bool { return strings.HasPrefix(string(kv.Key), "db.") })
	})
	if !database {
		t.Errorf("no database span in the trace")
	}
}

// next reads sub until an event of kind that ends or parks the turn, and
// returns it; it fails the test on another such event.
func next(t *testing.T, sub *engine.Subscription, kind session.EventType) session.Event {
	t.Helper()
	for ev := range sub.Events() {
		switch ev.Type {
		case kind:
			return ev
		case session.EventComplete, session.EventError, session.EventAsk:
			t.Fatalf("got a %s event (%s), want %s", ev.Type, ev.Content, kind)
		}
	}
	t.Fatalf("the events ended before a %s event: %v", kind, sub.Err())
	return session.Event{}
}

// gotTrace reports whether traces has id among what it got so far.
func gotTrace(traces <-chan trace.TraceID, id trace.TraceID) bool {
	for {
		select {
		case got := <-traces:
			if got == id {
				return true
			}
		default:
			return false
		}
	}
}
