package engine_test

import (
	"context"
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/pgtest"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/ledger/postgres"
	"github.com/ryanaldo34/tacklr/mcp"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/telemetry/export"
)

// recorded holds every span the tests end, through the standard SDK
// provider and the W3C propagator a host installs (export.Init), which are
// set once, before they run.
var recorded = tracetest.NewSpanRecorder()

func TestMain(m *testing.M) {
	if _, err := export.Init(context.Background(), export.Config{}); err != nil {
		panic(err)
	}
	telemetry.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorded)))
	m.Run()
}

// tracedMCPServer is an MCP server over HTTP with one tool, search, that
// sends the trace id of each request it gets on traces.
func tracedMCPServer(t *testing.T) (string, <-chan trace.TraceID) {
	t.Helper()
	srv := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "kb", Version: "v0.0.1"}, nil)
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: "search", Description: "Searches the knowledge base."},
		func(context.Context, *mcpsdk.CallToolRequest, struct{}) (*mcpsdk.CallToolResult, struct{}, error) {
			return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "found"}}}, struct{}{}, nil
		})
	traces := make(chan trace.TraceID, 64)
	mcpHandler := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return srv }, nil)
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if sc := trace.SpanContextFromContext(telemetry.FromHeaders(r.Context(), r.Header)); sc.IsValid() {
			select {
			case traces <- sc.TraceID():
			default:
			}
		}
		mcpHandler.ServeHTTP(w, r)
	}))
	// The session's harness keeps its MCP connection open after the test.
	t.Cleanup(func() {
		hs.CloseClientConnections()
		hs.Close()
	})
	return hs.URL, traces
}

// TestEngine_aTurnIsOneTraceThroughEverySystemItTouches: one prompt is one
// trace from the span of the caller's prompt request to the answer: the
// turn and its resume, which links the caller's resume request; each model
// request and tool call; the MCP server the tool reached, which got the
// trace; the specialist's turn in its own session; and the ledger's
// Postgres statements. Every span's parent is a span of the trace.
func TestEngine_aTurnIsOneTraceThroughEverySystemItTouches(t *testing.T) {
	t.Parallel()
	deploy := tacklr.NewTool(tacklr.ToolConfig{
		Name: "deploy", Middleware: []tacklr.Middleware{tacklr.AskPermission},
		Handler: func(context.Context) (string, error) { return "deployed", nil },
	})
	lookup := tacklr.NewTool(tacklr.ToolConfig{
		Name: "lookup", Handler: func(context.Context) (string, error) { return "42", nil },
	})
	call := func(ch chan<- testkit.Chunk, tc message.ToolCall) {
		ch <- testkit.Calls(tc)
	}
	say := func(ch chan<- testkit.Chunk, text string) {
		ch <- testkit.Text(text)
	}
	// The agent deploys (it asks first), searches the knowledge base over
	// MCP, and has the researcher look the answer up.
	model := testkit.HTTPModel(t, func(_ context.Context, msgs []*message.Message, _ []string, ch chan<- testkit.Chunk) {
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
	agent := tacklr.AgentOptions{
		Name: "releases", Model: model, MaxWindowSize: 8192, SystemPrompt: "test prompt", MCP: mcp.Client{},
		Tools:       []*tacklr.Tool{deploy},
		Specialists: []*tacklr.Specialist{{Name: "researcher", Description: "Looks things up.", Instructions: "You look up.", Model: model, Tools: []*tacklr.Tool{lookup}}},
	}
	cfg, err := pgxpool.ParseConfig(pgtest.Conn(t))
	if err != nil {
		t.Fatal(err)
	}
	postgres.Configure(cfg)
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	ledger, err := postgres.New(pool, postgres.Options{Schema: pgtest.Schema(t)})
	if err == nil {
		err = ledger.Setup(t.Context())
	}
	if err != nil {
		t.Fatal(err)
	}
	sessions := start(t, engine.Config{Agent: agent, Ledger: ledger, Sealer: sealer(t), Addr: "proc"})
	// Arrange
	ctx := t.Context()
	mcpURL, mcpTraces := tracedMCPServer(t)
	id, err := sessions.CreateSession(ctx, engine.CreateSession{MCPServers: []session.MCPServer{{Type: session.MCPHTTP, Name: "kb", URL: mcpURL}}})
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
	if err := sessions.Prompt(promptCtx, id, engine.Prompt{Text: "ship it"}); err != nil {
		t.Fatal(err)
	}
	promptSpan.End()
	asked := next(t, sub, session.EventAsk)
	resumeCtx, resumeSpan := telemetry.Tracer().Start(caller, "resume request")
	if err := sessions.Resume(resumeCtx, id, engine.Resume{CallID: asked.Ask.CallID, Answer: session.Answer{Option: session.AllowOnce}}); err != nil {
		t.Fatal(err)
	}
	resumeSpan.End()
	end := next(t, sub, session.EventComplete)
	// The end can reach the subscriber a moment before its turn's
	// span ends: wait for the spans the turn ends with, and for the
	// parent of every span.
	spans := traceOf(t, traceID, callerSpan, map[string]int{"invoke_agent releases": 2, "invoke_agent researcher": 1})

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
	for _, want := range []string{"prompt request", "invoke_agent releases", telemetry.OperationChat, "execute_tool deploy", "execute_tool search", "execute_tool spawn_specialist", "invoke_agent researcher", "execute_tool lookup"} {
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
// returns it; it fails the test on another such event or after 30 seconds.
func next(t *testing.T, sub *engine.Subscription, kind session.EventType) session.Event {
	t.Helper()
	for {
		select {
		case ev, ok := <-sub.Events():
			if !ok {
				t.Fatalf("the events ended before a %s event: %v", kind, sub.Err())
			}
			switch ev.Type {
			case kind:
				return ev
			case session.EventComplete, session.EventError, session.EventAsk:
				t.Fatalf("got a %s event (%s), want %s", ev.Type, ev.Content, kind)
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("no %s event in 30 seconds", kind)
		}
	}
}

// traceOf waits until the recorded spans of trace id have at least the
// count of each name of want, and the parent of each is root or among
// them, and returns them all.
func traceOf(t *testing.T, id trace.TraceID, root trace.SpanID, want map[string]int) []sdktrace.ReadOnlySpan {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		var spans []sdktrace.ReadOnlySpan
		have := map[string]int{}
		ids := map[trace.SpanID]bool{root: true}
		for _, s := range recorded.Ended() {
			if s.SpanContext().TraceID() == id {
				spans = append(spans, s)
				have[s.Name()]++
				ids[s.SpanContext().SpanID()] = true
			}
		}
		done := true
		for name, n := range want {
			done = done && have[name] >= n
		}
		for _, s := range spans {
			done = done && ids[s.Parent().SpanID()]
		}
		if done || time.Now().After(deadline) {
			return spans
		}
		time.Sleep(50 * time.Millisecond)
	}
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
