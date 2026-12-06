package engine_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/mcp"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// lockedMCPServer is an MCP server over HTTP with one tool, search, that
// answers only requests with header Authorization: Bearer token, and
// counts the sessions clients open on it.
func lockedMCPServer(t *testing.T, token string, opened *atomic.Int32) string {
	t.Helper()
	srv := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "kb", Version: "v0.0.1"}, nil)
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: "search", Description: "Searches the knowledge base."},
		func(context.Context, *mcpsdk.CallToolRequest, struct{}) (*mcpsdk.CallToolResult, struct{}, error) {
			return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "found"}}}, struct{}{}, nil
		})
	handler := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server {
		opened.Add(1)
		return srv
	}, nil)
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
// the token of its credential in the host's Credentials, keeps its
// connection for the session's next turn, and its log holds no token.
func TestEngine_aSessionsMCPServerConnectsWithTheHostsCredentialAcrossItsTurns(t *testing.T) {
	t.Parallel()
	// Arrange
	const token = "kb-secret"
	var opened atomic.Int32
	url := lockedMCPServer(t, token, &opened)
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		if last := testkit.LastMessage(msgs); last.Role == message.RoleTool {
			return testkit.Text("answer: " + last.Content)
		}
		return testkit.Calls(message.ToolCall{ID: "s" + testkit.LastMessage(msgs).Content, Name: "search", Namespace: "kb", Arguments: `{}`})
	})
	L := memory.New()
	creds := testcreds.New(mount.Credential{Name: session.MCPCredential("kb"), Token: token})
	e := start(t, engine.Config{Agent: tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, MCP: mcp.Client{}}, Ledger: L, Credentials: creds, Addr: "proc"})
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
	if opened.Load() != 1 {
		t.Fatalf("%d MCP sessions opened; want the one the session kept", opened.Load())
	}
	rec, err := L.Session(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := L.Read(t.Context(), id, 1, rec.Tail)
	if err != nil {
		t.Fatal(err)
	}
	for _, en := range entries {
		rows, err := L.State(t.Context(), id, en.Seq)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(en.Value), token) {
			t.Fatalf("entry %d %s holds the credential: %s", en.Seq, en.Kind, en.Value)
		}
		for _, r := range rows {
			if strings.Contains(string(r.Value), token) {
				t.Fatalf("row %s %s at %d holds the credential", r.Kind, r.Key, en.Seq)
			}
		}
	}
}
