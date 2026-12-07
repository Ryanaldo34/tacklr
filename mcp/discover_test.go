package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

// TestConnect_failsNamingEachServerThatDoesNotAnswer: a command that does
// not start, a server that does not answer or does not speak MCP, and one
// that connects but cannot list its tools each fail the connect, which
// names them; the streamable HTTP and SSE servers that answer give their
// tools.
func TestConnect_failsNamingEachServerThatDoesNotAnswer(t *testing.T) {
	t.Parallel()
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusInternalServerError)
	}))
	t.Cleanup(broken.Close)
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

	answering := []session.MCPServer{
		{Type: session.MCPHTTP, Name: "good", URL: good.URL},
		{Type: session.MCPSSE, Name: "events", URL: events.URL},
	}

	_, _, failed := Client{}.Connect(t.Context(), append([]session.MCPServer{
		{Name: "missing command", Command: "/nonexistent/mcp-server"},
		{Type: session.MCPHTTP, Name: "nothing listening", URL: "http://127.0.0.1:1"},
		{Type: session.MCPHTTP, Name: "broken", URL: broken.URL},
		{Type: session.MCPHTTP, Name: "nolist", URL: noList.URL},
	}, answering...))
	tools, closeAll, err := Client{}.Connect(t.Context(), answering)

	for _, name := range []string{"missing command", "nothing listening", "broken", `"nolist": list tools`} {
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

// TestConnect_aStatelessServerListsAndCallsItsTools: a streamable HTTP
// server that keeps no session (it refuses the GET stream and the
// session's DELETE) lists its tools, answers a call, and closes.
func TestConnect_aStatelessServerListsAndCallsItsTools(t *testing.T) {
	t.Parallel()
	// Arrange
	srv := pingServer()
	hs := httptest.NewServer(mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return srv }, &mcpsdk.StreamableHTTPOptions{Stateless: true}))
	t.Cleanup(hs.Close)

	// Act
	tools, closeAll, err := Client{}.Connect(t.Context(), []session.MCPServer{{Type: session.MCPHTTP, Name: "stateless", URL: hs.URL}})
	if err != nil {
		t.Fatal(err)
	}
	pong, callErr := tools[0].Call(t.Context(), json.RawMessage(`{}`))
	closeErr := closeAll()

	// Assert
	if len(tools) != 1 || tools[0].Name != "ping" || callErr != nil || pong != "pong" || closeErr != nil {
		t.Fatalf("tools %+v, call %q %v, close %v; want ping listed, its answer, and a clean close", tools, pong, callErr, closeErr)
	}
}

// TestConnect_closingFailsNamingAServerThatWentAway: closing the
// connection to a server that is gone fails, naming the server.
func TestConnect_closingFailsNamingAServerThatWentAway(t *testing.T) {
	t.Parallel()
	// Arrange
	srv := pingServer()
	hs := httptest.NewServer(mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return srv }, nil))
	_, closeAll, err := Client{}.Connect(t.Context(), []session.MCPServer{{Type: session.MCPHTTP, Name: "gone", URL: hs.URL}})
	if err != nil {
		t.Fatal(err)
	}
	hs.CloseClientConnections()
	hs.Close()

	// Act
	err = closeAll()

	// Assert
	if err == nil || !strings.Contains(err.Error(), `mcp server "gone": close`) {
		t.Fatalf("close = %v, want it to name the server", err)
	}
}

// TestClient_callToolReturnsWhatTheServerAnswers: the client lists every page
// of tools, and a call sends the server's headers and returns the tool's
// text or its structured result, also when the result has no text. A tool
// error joins its texts, a JSON-RPC error names its code and data,
// arguments that are not a JSON object are refused, and a call after the
// connections close names the closed connection.
func TestClient_callToolReturnsWhatTheServerAnswers(t *testing.T) {
	t.Parallel()
	type kv struct {
		K string `json:"k"`
	}
	srv := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "shapes", Version: "v0.0.1"}, nil)
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: "obj", Title: "FromTitle"},
		func(context.Context, *mcpsdk.CallToolRequest, struct{}) (*mcpsdk.CallToolResult, kv, error) {
			return nil, kv{K: "v"}, nil
		})
	for _, name := range []string{"fail", "rpc"} {
		mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: name, Description: name},
			func(context.Context, *mcpsdk.CallToolRequest, struct{}) (*mcpsdk.CallToolResult, struct{}, error) {
				return &mcpsdk.CallToolResult{IsError: true, Content: []mcpsdk.Content{
					&mcpsdk.TextContent{Text: "nope"}, &mcpsdk.TextContent{Text: "denied"},
				}}, struct{}{}, nil
			})
	}
	mcpHandler := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return srv }, nil)
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer shhh" {
			http.Error(w, "no token", http.StatusUnauthorized)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var call struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params struct {
				Name   string `json:"name"`
				Cursor string `json:"cursor"`
			} `json:"params"`
		}
		_ = json.Unmarshal(body, &call)
		answer := func(payload string) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":` + string(call.ID) + `,` + payload + `}`))
		}
		switch {
		case call.Method == "tools/call" && call.Params.Name == "rpc":
			answer(`"error":{"code":-32602,"message":"invalid params","data":{"detail":"missing field"}}`)
		case call.Method == "tools/call" && call.Params.Name == "raw":
			answer(`"result":{"content":[],"structuredContent":{"k":"raw"}}`)
		case call.Method == "tools/list" && call.Params.Cursor == "":
			answer(`"result":{"tools":[{"name":"raw","inputSchema":{"type":"object"}}],"nextCursor":"more"}`)
		case call.Method == "tools/list":
			r.Body = io.NopCloser(bytes.NewReader(bytes.Replace(body, []byte(`"cursor":"more"`), nil, 1)))
			mcpHandler.ServeHTTP(w, r)
		default:
			r.Body = io.NopCloser(bytes.NewReader(body))
			mcpHandler.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(hs.Close)

	tools, closeAll, err := Client{}.Connect(t.Context(), []session.MCPServer{
		{Type: session.MCPHTTP, Name: "svc", URL: hs.URL, Headers: []session.MCPHeader{{Name: "Authorization", Value: "Bearer shhh"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]session.MCPTool{}
	for _, tool := range tools {
		byName[tool.Name] = tool
	}
	call := func(name string) (string, error) { return byName[name].Call(t.Context(), json.RawMessage(`{}`)) }

	structured, structuredErr := call("obj")
	raw, rawErr := call("raw")
	_, toolErr := call("fail")
	_, rpcErr := call("rpc")
	_, argsErr := byName["obj"].Call(t.Context(), json.RawMessage(`[1]`))
	_ = closeAll()
	_, closedErr := call("obj")

	if byName["obj"].Description != "FromTitle" || byName["obj"].Server != "svc" {
		t.Errorf("tool = %+v, want the title as its description", byName["obj"])
	}
	if structuredErr != nil || structured != `{"k":"v"}` || rawErr != nil || raw != `{"k":"raw"}` {
		t.Errorf("structured result = %q %v, with no text = %q %v, want its JSON", structured, structuredErr, raw, rawErr)
	}
	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"a tool error":                     {toolErr, `mcp server "svc": call tool "fail": nope; denied`},
		"arguments that are not an object": {argsErr, `mcp server "svc": call tool "obj": arguments are not a JSON object`},
		"a json-rpc error":                 {rpcErr, `mcp server "svc": call tool "rpc": JSON-RPC error -32602 {"detail":"missing field"}: calling "tools/call": invalid params`},
		"a closed connection":              {closedErr, `mcp server "svc": call tool "obj": connection closed`},
	} {
		if tc.err == nil || !strings.Contains(tc.err.Error(), tc.want) {
			t.Errorf("%s = %v, want %q", name, tc.err, tc.want)
		}
	}
	if !errors.Is(closedErr, mcpsdk.ErrConnectionClosed) {
		t.Errorf("call after close = %v, want ErrConnectionClosed", closedErr)
	}
}
