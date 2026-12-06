package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os/exec"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/session"

	mcpjsonrpc "github.com/modelcontextprotocol/go-sdk/jsonrpc"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// client is a connection to one MCP server.
type client struct {
	config  session.MCPServer
	session *mcpsdk.ClientSession
}

// connect connects to the server over its transport, which the agent
// validated (session.MCPServer.Validate): HTTP, SSE, or a stdio command
// with env as its environment.
func (c *client) connect(ctx context.Context, env []string) error {
	var transport mcpsdk.Transport
	switch c.config.Type {
	case session.MCPHTTP:
		transport = &mcpsdk.StreamableClientTransport{Endpoint: c.config.URL, HTTPClient: buildHTTPClient(c.config)}
	case session.MCPSSE:
		transport = &mcpsdk.SSEClientTransport{Endpoint: c.config.URL, HTTPClient: buildHTTPClient(c.config)}
	default:
		cmd := exec.Command(c.config.Command, c.config.Args...)
		cmd.Env = env
		transport = &mcpsdk.CommandTransport{Command: cmd}
	}
	sdk := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "tacklr", Version: "v1.0.0"}, nil)
	s, err := sdk.Connect(ctx, transport, nil)
	if err != nil {
		return c.fail("connect", err)
	}
	c.session = s
	return nil
}

// defaultMCPHostEnvironment are the host variables every stdio server gets.
var defaultMCPHostEnvironment = []string{"HOME", "LANG", "LC_ALL", "PATH", "TMPDIR"}

// environment is the sorted environment of a stdio server's command, from
// host (KEY=value entries): every host variable when m inherits the
// host's, else only the default ones and those m names, then the server's
// own variables over them.
func (m Client) environment(host []string, config session.MCPServer) []string {
	allowed := append(slices.Clone(defaultMCPHostEnvironment), m.HostEnv...)
	values := map[string]string{}
	for _, entry := range host {
		if name, value, _ := strings.Cut(entry, "="); m.InheritHostEnv || slices.Contains(allowed, name) {
			values[name] = value
		}
	}
	for _, env := range config.Env {
		values[env.Name] = env.Value
	}
	out := make([]string, 0, len(values))
	for _, name := range slices.Sorted(maps.Keys(values)) {
		out = append(out, name+"="+values[name])
	}
	return out
}

// callTool calls tool name with raw, a JSON object, and returns its text,
// or its structured result as JSON when it has no text. It fails for
// arguments that are not a JSON object, a call that fails, and a tool
// that reports an error, with its texts.
func (c *client) callTool(ctx context.Context, name string, raw json.RawMessage) (string, error) {
	op := fmt.Sprintf("call tool %q", name)
	var args map[string]any
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &args); err != nil {
			return "", c.fail(op, fmt.Errorf("arguments are not a JSON object: %w", err))
		}
	}
	res, err := c.session.CallTool(ctx, &mcpsdk.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		return "", c.fail(op, err)
	}
	var texts []string
	for _, content := range res.Content {
		if tc, ok := content.(*mcpsdk.TextContent); ok {
			texts = append(texts, tc.Text)
		}
	}
	if res.IsError {
		return "", c.fail(op, errors.New(strings.Join(texts, "; ")))
	}
	text := strings.Join(texts, "")
	if text == "" && res.StructuredContent != nil {
		b, _ := json.Marshal(res.StructuredContent)
		text = string(b)
	}
	return text, nil
}

// fail is err of operation op on the server: a JSON-RPC error with its
// code and data.
func (c *client) fail(op string, err error) error {
	if rpc, ok := errors.AsType[*mcpjsonrpc.Error](err); ok {
		err = fmt.Errorf("JSON-RPC error %d %s: %w", rpc.Code, rpc.Data, err)
	}
	return fmt.Errorf("mcp server %q: %s: %w", c.config.Name, op, err)
}

// close ends the client's session. A server that does not allow the
// session's DELETE (405) closed it.
func (c *client) close() error {
	err := c.session.Close()
	if httpErr, ok := errors.AsType[*httpError](err); ok && httpErr.Status == http.StatusMethodNotAllowed {
		return nil
	}
	if err != nil {
		return c.fail("close", err)
	}
	return nil
}
