//go:build integration

package engine_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger/postgres"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/pgtest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// TestEngine_aTurnIsOneTraceThroughEverySystemItTouches: one prompt is one
// trace from the span of the caller's prompt request to the answer: the
// turn and its resume, which links the caller's resume request; each model
// request and tool call; the MCP server the tool reached, in its call's
// span, which got the trace; the specialist's turn in its own session; and the ledger's
// Postgres statements. Every span's parent is a span of the trace.
func TestEngine_aTurnIsOneTraceThroughEverySystemItTouches(t *testing.T) {
	t.Parallel()
	// Arrange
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
	mcpTraces := make(chan trace.TraceID, 64)
	mcpURL := mcpServer(t, func(r *http.Request, _ []byte) {
		if sc := trace.SpanContextFromContext(telemetry.FromHeaders(r.Context(), r.Header)); sc.IsValid() {
			select {
			case mcpTraces <- sc.TraceID():
			default:
			}
		}
	})
	ledger := pgLedger(t)
	m := researching([]string{"deploy", "spawn_specialist"}, []string{"lookup"})
	m.Agents[0].Name = "releases"
	m.Tools[0].Middleware.Before = true
	sessions, _ := hostedWith(t, engine.Config{Ledger: ledger}, model, m, registrytest.Tools{
		Tools: map[string]func(registrytest.Call){
			"deploy": func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "deployed"}) },
			"lookup": func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "42"}) },
			"spawn_specialist": func(c registrytest.Call) {
				var args struct {
					Specialist string `json:"specialist"`
					Task       string `json:"task_description_and_context"`
				}
				_ = json.Unmarshal([]byte(c.Call.Arguments), &args)
				_, err := c.Ask("", agenthost.TypeChildrenSpawn, agenthost.Spawn{Specialist: args.Specialist, Task: args.Task, Block: true}, new(agenthost.Child))
				_, _ = c.End(agenthost.End{Error: errorOf(err)})
			},
		},
		Middleware: func(string, agenthost.Invocation) (any, *agenthost.Error) {
			return agenthost.Instructions{Instructions: []agenthost.Instruction{{Kind: agenthost.InstructAsk}}}, nil
		},
	})
	ctx := t.Context()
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

// pgLedger is a Postgres ledger in a schema of its own, traced as a
// host's is (postgres.Configure).
func pgLedger(t *testing.T) *postgres.Store {
	t.Helper()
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
	s := postgres.New(pool, postgres.Options{Schema: pgtest.Schema(t)})
	if err := s.Setup(t.Context()); err != nil {
		t.Fatal(err)
	}
	return s
}

// TestEngine_anAgentHostsBrainIsBuiltFromItsSecrets: an agent host whose
// knowledge names a Postgres store, a graph and an embeddings API gets a
// brain on them, from the DSN and the key of its secrets: its agent saves
// notes, links them, finds them and follows the link.
func TestEngine_anAgentHostsBrainIsBuiltFromItsSecrets(t *testing.T) {
	t.Parallel()
	// Arrange
	url, embedded := embeddings(t)
	k, brain := notes(url)
	k.Store = agenthost.Backend{Kind: "postgres"}
	brain.Store = agenthost.DSN{DSN: pgtest.Conn(t)}
	k.Graph, brain.Graph = &agenthost.Backend{Kind: "memory"}, &agenthost.DSN{}
	k.Relations = []agenthost.Relation{{Relation: "about", From: []string{"note"}, To: []string{"note"}}}
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		results := openaitest.ToolResults(msgs)
		switch len(results) {
		case 0:
			return openaitest.Calls(
				openaitest.Call("s1", "save", `{"kind":"note","title":"Alpha","content":"alpha launch"}`),
				openaitest.Call("s2", "save", `{"kind":"note","title":"Bravo","content":"bravo launches"}`))
		case 2:
			return openaitest.Calls(openaitest.Call("l1", "link", fmt.Sprintf(`{"from":%q,"to":%q,"relation":"about"}`, idOf(t, results[0]), idOf(t, results[1]))))
		case 3:
			return openaitest.Calls(
				openaitest.Call("q1", "search", `{"query":"alpha launch"}`),
				openaitest.Call("r1", "related", fmt.Sprintf(`{"ref":%q}`, idOf(t, results[0]))))
		}
		return openaitest.Text("done")
	})
	manifest, secrets := librarians(model, k, brain)
	e := registered(t, engine.Config{}, manifest, secrets, registrytest.Tools{Tools: knows()})
	id := create(t, e, session.Create{})

	// Act
	got := results(prompt(t, e, id, "go"))

	// Assert
	all := strings.Join(got, "\n")
	if len(got) != 5 || !strings.Contains(all, `"type": "about"`) || !strings.Contains(all, `"score"`) || embedded.Load() == 0 {
		t.Fatalf("results %q, %d embeddings; want Alpha found and Bravo related, embedded by the API", got, embedded.Load())
	}
}
