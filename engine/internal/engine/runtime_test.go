package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ryanaldo34/tacklr/engine/internal/engine"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/engine/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// mcpServer is an MCP server over HTTP with one tool, search, which
// answers found; seen gets each request, with its body, and the server
// serves it when seen reports true, else refuses it as down.
func mcpServer(t *testing.T, seen func(r *http.Request, body []byte) bool) string {
	t.Helper()
	srv := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "kb", Version: "v0.0.1"}, nil)
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: "search", Description: "Searches the knowledge base."},
		func(context.Context, *mcpsdk.CallToolRequest, struct{}) (*mcpsdk.CallToolResult, struct{}, error) {
			return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "found"}}}, struct{}{}, nil
		})
	handler := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return srv }, nil)
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !seen(r, body) {
			http.Error(w, "the server is down", http.StatusServiceUnavailable)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		hs.CloseClientConnections()
		hs.Close()
	})
	return hs.URL
}

// TestEngine_aSessionKeepsItsMCPConnectionUntilItsServersChange: the MCP
// server a prompt brings serves the session's later turns over the
// connection its first turn opened; a prompt that changes the session's
// servers connects again.
func TestEngine_aSessionKeepsItsMCPConnectionUntilItsServersChange(t *testing.T) {
	t.Parallel()
	// Arrange
	var connects atomic.Int32
	url := mcpServer(t, func(_ *http.Request, body []byte) bool {
		if bytes.Contains(body, []byte(`"method":"initialize"`)) {
			connects.Add(1)
		}
		return true
	})
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if last := openaitest.LastMessage(msgs); last.Role == message.RoleTool {
			return openaitest.Text("answer: " + last.Content)
		}
		return openaitest.Calls(message.ToolCall{ID: "s" + openaitest.LastMessage(msgs).Content, Name: "search", Namespace: "kb", Arguments: `{}`})
	})
	e, _ := hosted(t, model, registrytest.Manifest(), registrytest.Tools{})
	id := create(t, e, session.Create{})
	server := session.MCPServer{Type: session.MCPHTTP, Name: "kb", URL: url}
	moved := server
	moved.Headers = []session.MCPHeader{{Name: "X-Tenant", Value: "b"}}
	promptWith := func(text string, servers []session.MCPServer) []session.Event {
		return turn(t, e, id, func() error {
			return e.Prompt(t.Context(), id, "", session.Prompt{Text: text, MCPServers: servers})
		})
	}

	// Act
	first := promptWith("1", []session.MCPServer{server})
	second := promptWith("2", nil)
	kept := connects.Load()
	third := promptWith("3", []session.MCPServer{moved})

	// Assert
	for _, evs := range [][]session.Event{first, second, third} {
		if last(evs).Type != session.EventComplete || !slices.Equal(results(evs), []string{"found"}) {
			t.Fatalf("a turn ended %+v with results %q; want it answered from the MCP server", last(evs), results(evs))
		}
	}
	if kept != 1 || connects.Load() != 2 {
		t.Fatalf("connections after two turns %d, after the servers changed %d; want 1, then 2", kept, connects.Load())
	}
}

// TestEngine_aStepStopsTheJobAndTheSpecialistItsCallsCancel: calls that
// cancel the session's running job and specialist stop both: the job is
// cancelled in its agent host, the specialist ends cancelled, and the
// turn ends with neither running.
func TestEngine_aStepStopsTheJobAndTheSpecialistItsCallsCancel(t *testing.T) {
	t.Parallel()
	// Arrange
	stopped := make(chan struct{})
	tools := map[string]func(registrytest.Call){
		"watch": queue("watch", func(c registrytest.Call) agenthost.End {
			for {
				if ev, err := c.Recv(); err != nil || ev.Type == agenthost.TypeJobCancel {
					break
				}
			}
			close(stopped)
			return agenthost.End{}
		}),
		"spawn_specialist": spawns("researcher", "slow", false, false),
		"cancel_child": func(c registrytest.Call) {
			var args agenthost.ChildID
			_ = json.Unmarshal([]byte(c.Call.Arguments), &args)
			_, err := c.Ask("", agenthost.TypeChildrenCancel, args, new(struct{}))
			_, _ = c.End(agenthost.End{Output: "cancelled", Error: errorOf(err)})
		},
	}
	model := openaitest.URL(t, func(ctx context.Context, msgs []*message.Message, _ []string, ch chan<- openaitest.Chunk) {
		results := openaitest.ToolResults(msgs)
		switch {
		case openaitest.LastMessage(msgs).Content == "slow":
			<-ctx.Done()
		case len(results) == 0:
			ch <- openaitest.Calls(openaitest.Call("w1", "watch", `{}`), openaitest.Call("sp1", "spawn_specialist", `{}`))
		case len(results) == 2:
			specialist, _, _ := strings.Cut(strings.TrimPrefix(results[1], "Specialist "), " ")
			ch <- openaitest.Calls(
				openaitest.Call("x1", "cancel_child", fmt.Sprintf(`{"id":%q}`, strings.TrimPrefix(results[0], "queued "))),
				openaitest.Call("x2", "cancel_child", fmt.Sprintf(`{"id":%q}`, specialist)),
			)
		default:
			ch <- openaitest.Text("done")
		}
	})
	L := memory.New()
	e, _ := hostedWith(t, engine.Config{Ledger: L}, model, researching([]string{"cancel_child", "spawn_specialist", "watch"}, nil), registrytest.Tools{Tools: tools})
	ctx := t.Context()
	id := create(t, e, session.Create{})

	// Act
	end := last(prompt(t, e, id, "go"))
	jobs, jobsErr := e.Jobs(ctx, id)
	<-stopped
	children, err := L.Children(ctx, id)
	if err != nil || len(children) != 1 {
		t.Fatalf("children %v %v; want the specialist", children, err)
	}
	sub, err := e.Subscribe(ctx, children[0], 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventEnded })
	specialist, specialistErr := e.Status(ctx, children[0])

	// Assert
	if end.Type != session.EventComplete || jobsErr != nil || len(jobs) != 0 {
		t.Fatalf("end %+v, jobs %+v %v; want the turn complete with none running", end, jobs, jobsErr)
	}
	if specialistErr != nil || specialist.State != session.Failed || specialist.Result != context.Canceled.Error() {
		t.Fatalf("the specialist %+v %v; want it ended cancelled", specialist, specialistErr)
	}
}
