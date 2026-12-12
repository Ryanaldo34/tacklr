package mcp

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/session"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// pingServer is an MCP server with one tool, ping, which answers pong.
func pingServer() *mcpsdk.Server {
	srv := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "ok", Version: "v0.0.1"}, nil)
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: "ping"},
		func(context.Context, *mcpsdk.CallToolRequest, struct{}) (*mcpsdk.CallToolResult, struct{}, error) {
			return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "pong"}}}, struct{}{}, nil
		})
	return srv
}

// TestConnect_failsNamingEachServerThatDoesNotAnswer: a server that is
// not there, and a server that connects but cannot list its tools, each
// fail the connect, which names them; the streamable HTTP and SSE servers
// that answer give their tools.
func TestConnect_failsNamingEachServerThatDoesNotAnswer(t *testing.T) {
	t.Parallel()
	srv := pingServer()
	mcpHandler := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return srv }, nil)
	good := httptest.NewServer(mcpHandler)
	t.Cleanup(good.Close)
	events := httptest.NewServer(mcpsdk.NewSSEHandler(func(*http.Request) *mcpsdk.Server { return srv }, nil))
	t.Cleanup(events.Close)
	noList := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"tools/list"`) {
			http.Error(w, "no tools", http.StatusInternalServerError)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		mcpHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(noList.Close)
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()

	answering := []session.MCPServer{
		{Type: session.MCPHTTP, Name: "good", URL: good.URL},
		{Type: session.MCPSSE, Name: "events", URL: events.URL},
	}

	_, _, failed := Connect(t.Context(), append([]session.MCPServer{
		{Type: session.MCPHTTP, Name: "gone", URL: gone.URL},
		{Type: session.MCPHTTP, Name: "nolist", URL: noList.URL},
	}, answering...))
	tools, closeAll, err := Connect(t.Context(), answering)

	for _, name := range []string{`"gone": connect`, `"nolist": list tools`} {
		if failed == nil || !strings.Contains(failed.Error(), name) {
			t.Errorf("connect = %v, want it to name %s", failed, name)
		}
	}
	var got []string
	for _, tool := range tools {
		got = append(got, tool.Server+"/"+tool.Name)
	}
	if err != nil || strings.Join(got, ",") != "good/ping,events/ping" || closeAll() != nil {
		t.Fatalf("tools = %v (%v), want good's and events' ping", got, err)
	}
}
