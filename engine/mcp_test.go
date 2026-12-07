package engine_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/mcp"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
)

// countedMCPServer is an MCP server over HTTP with one tool, search, and
// the count of the connections clients open to it.
func countedMCPServer(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	srv := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "kb", Version: "v0.0.1"}, nil)
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: "search", Description: "Searches the knowledge base."},
		func(context.Context, *mcpsdk.CallToolRequest, struct{}) (*mcpsdk.CallToolResult, struct{}, error) {
			return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "found"}}}, struct{}{}, nil
		})
	handler := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return srv }, nil)
	var connects atomic.Int32
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if bytes.Contains(body, []byte(`"method":"initialize"`)) {
			connects.Add(1)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		hs.CloseClientConnections()
		hs.Close()
	})
	return hs.URL, &connects
}

// TestEngine_aSessionKeepsItsMCPConnectionUntilItsServersChange: the MCP
// server a prompt brings serves the session's later turns over the
// connection its first turn opened; a prompt that changes the session's
// servers connects again.
func TestEngine_aSessionKeepsItsMCPConnectionUntilItsServersChange(t *testing.T) {
	t.Parallel()
	// Arrange
	url, connects := countedMCPServer(t)
	model := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		if last := openaitest.LastMessage(msgs); last.Role == message.RoleTool {
			return openaitest.Text("answer: " + last.Content)
		}
		return openaitest.Calls(message.ToolCall{ID: "s" + openaitest.LastMessage(msgs).Content, Name: "search", Namespace: "kb", Arguments: `{}`})
	})
	e := start(t, engine.Config{Agent: tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, MCP: mcp.Client{}}, Ledger: memory.New(), Addr: "proc"})
	id := create(t, e, engine.CreateSession{})
	server := session.MCPServer{Type: session.MCPHTTP, Name: "kb", URL: url}
	moved := server
	moved.Headers = []session.MCPHeader{{Name: "X-Tenant", Value: "b"}}
	promptWith := func(text string, servers []session.MCPServer) []session.Event {
		return turn(t, e, id, func() error {
			return e.Prompt(t.Context(), id, engine.Prompt{Text: text, MCPServers: servers})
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
