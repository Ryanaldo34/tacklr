package engine_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/mcp"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// lockedMCPServer is an MCP server over HTTP with one tool, search, that
// answers only requests with header Authorization: Bearer token.
func lockedMCPServer(t *testing.T, token string) string {
	t.Helper()
	srv := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "kb", Version: "v0.0.1"}, nil)
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: "search", Description: "Searches the knowledge base."},
		func(context.Context, *mcpsdk.CallToolRequest, struct{}) (*mcpsdk.CallToolResult, struct{}, error) {
			return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "found"}}}, struct{}{}, nil
		})
	handler := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return srv }, nil)
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		hs.CloseClientConnections()
		hs.Close()
	})
	return hs.URL
}

// TestEngine_aSessionsMCPServerConnectsWithTheHostsCredentialAcrossItsTurns:
// an MCP server a prompt brings, which needs a bearer token, connects with
// the token of its credential in the host's Credentials, for each of the
// session's turns.
func TestEngine_aSessionsMCPServerConnectsWithTheHostsCredentialAcrossItsTurns(t *testing.T) {
	t.Parallel()
	// Arrange
	const token = "kb-secret"
	url := lockedMCPServer(t, token)
	model := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		if last := openaitest.LastMessage(msgs); last.Role == message.RoleTool {
			return openaitest.Text("answer: " + last.Content)
		}
		return openaitest.Calls(message.ToolCall{ID: "s" + openaitest.LastMessage(msgs).Content, Name: "search", Namespace: "kb", Arguments: `{}`})
	})
	creds := testcreds.New(mount.Credential{Name: session.MCPCredential("kb"), Token: token})
	e := start(t, engine.Config{Agent: tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, MCP: mcp.Client{}}, Ledger: memory.New(), Credentials: creds, Addr: "proc"})
	server := session.MCPServer{Type: session.MCPHTTP, Name: "kb", URL: url, Credential: "Authorization"}
	id := create(t, e, engine.CreateSession{})

	// Act
	first := last(turn(t, e, id, func() error {
		return e.Prompt(t.Context(), id, engine.Prompt{Text: "1", MCPServers: []session.MCPServer{server}})
	}))
	second := last(prompt(t, e, id, "2"))

	// Assert
	if first.Type != session.EventComplete || second.Type != session.EventComplete {
		t.Fatalf("turns ended %+v, %+v; want both answered from the MCP server", first, second)
	}
}
