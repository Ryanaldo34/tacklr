package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/session"

	mcpjsonrpc "github.com/modelcontextprotocol/go-sdk/jsonrpc"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

var errTransportNotSupported = errors.New("mcp transport not supported")

// client wraps a connection to a single MCP server.
type client struct {
	config  session.MCPServer
	log     *slog.Logger
	sdk     *mcpsdk.Client
	session *mcpsdk.ClientSession
}

func newClient(cfg session.MCPServer, log *slog.Logger) *client {
	return &client{config: cfg, log: log}
}

func (c *client) connect(ctx context.Context) error {
	transport, err := c.buildTransport()
	if err != nil {
		return err
	}

	c.sdk = mcpsdk.NewClient(&mcpsdk.Implementation{
		Name:    "tackle-harness",
		Version: "v1.0.0",
	}, nil)

	session, err := c.sdk.Connect(ctx, transport, nil)
	if err != nil {
		return c.interpretError("connect", err)
	}
	c.session = session
	return nil
}

func (c *client) buildTransport() (mcpsdk.Transport, error) {
	switch c.config.Type {
	case "", session.MCPStdio:
		if c.config.Command == "" {
			return nil, fmt.Errorf("mcp server %q: command is required for stdio transport", c.config.Name)
		}
		cmd := exec.Command(c.config.Command, c.config.Args...)
		cmd.Env = environment(os.Environ(), c.config)
		return &mcpsdk.CommandTransport{Command: cmd}, nil
	case session.MCPHTTP:
		if c.config.URL == "" {
			return nil, fmt.Errorf("mcp server %q: url is required for http transport", c.config.Name)
		}
		return &mcpsdk.StreamableClientTransport{
			Endpoint:   c.config.URL,
			HTTPClient: buildHTTPClient(c.config),
		}, nil
	case session.MCPSSE:
		if c.config.URL == "" {
			return nil, fmt.Errorf("mcp server %q: url is required for sse transport", c.config.Name)
		}
		return &mcpsdk.SSEClientTransport{
			Endpoint:   c.config.URL,
			HTTPClient: buildHTTPClient(c.config),
		}, nil
	default:
		return nil, fmt.Errorf("mcp server %q: unsupported transport %q: %w", c.config.Name, c.config.Type, errTransportNotSupported)
	}
}

// defaultMCPHostEnvironment are the host variables every stdio server gets.
var defaultMCPHostEnvironment = []string{"HOME", "LANG", "LC_ALL", "PATH", "TMPDIR"}

// environment is the sorted environment of a stdio server's command, from
// host (KEY=value entries): every host variable when the server inherits
// the host's, else only the default ones and those it names, then its own
// variables over them. A variable of its own whose name is empty or holds
// "=" is left out.
func environment(host []string, config session.MCPServer) []string {
	allowed := append(slices.Clone(defaultMCPHostEnvironment), config.HostEnv...)
	values := map[string]string{}
	for _, entry := range host {
		if name, value, _ := strings.Cut(entry, "="); config.InheritHostEnv || slices.Contains(allowed, name) {
			values[name] = value
		}
	}
	for _, env := range config.Env {
		if env.Name != "" && !strings.Contains(env.Name, "=") {
			values[env.Name] = env.Value
		}
	}
	out := make([]string, 0, len(values))
	for _, name := range slices.Sorted(maps.Keys(values)) {
		out = append(out, name+"="+values[name])
	}
	return out
}

func (c *client) listTools(ctx context.Context) ([]*mcpsdk.Tool, error) {
	var all []*mcpsdk.Tool
	cursor := ""
	for {
		params := &mcpsdk.ListToolsParams{}
		if cursor != "" {
			params.Cursor = cursor
		}
		res, err := c.session.ListTools(ctx, params)
		if err != nil {
			return nil, c.interpretError("list tools", err)
		}
		all = append(all, res.Tools...)
		if res.NextCursor == "" {
			break
		}
		cursor = res.NextCursor
	}
	return all, nil
}

func (c *client) callTool(ctx context.Context, name string, args map[string]any) (string, error) {
	res, err := c.session.CallTool(ctx, &mcpsdk.CallToolParams{
		Name:      name,
		Arguments: args,
	})
	if err != nil {
		return "", c.interpretError(fmt.Sprintf("call tool %q", name), err)
	}
	if res.IsError {
		var parts []string
		for _, content := range res.Content {
			if tc, ok := content.(*mcpsdk.TextContent); ok {
				parts = append(parts, tc.Text)
			}
		}
		return "", fmt.Errorf("mcp server %q: tool %q error: %s", c.config.Name, name, strings.Join(parts, "; "))
	}

	var text string
	for _, content := range res.Content {
		if tc, ok := content.(*mcpsdk.TextContent); ok {
			text += tc.Text
		}
	}
	if text == "" && res.StructuredContent != nil {
		// The SDK decoded it from JSON, so it encodes again.
		b, _ := json.Marshal(res.StructuredContent)
		text = string(b)
	}
	return text, nil
}

func (c *client) interpretError(operation string, err error) error {
	if rpcErr, ok := errors.AsType[*mcpjsonrpc.Error](err); ok {
		suffix := ""
		if len(rpcErr.Data) > 0 {
			suffix = fmt.Sprintf(" (data: %s)", string(rpcErr.Data))
		}
		return fmt.Errorf("mcp server %q: %s: JSON-RPC error %d: %s%s: %w",
			c.config.Name, operation, rpcErr.Code, rpcErr.Message, suffix, err)
	}

	if httpErr, ok := errors.AsType[*httpError](err); ok {
		return fmt.Errorf("mcp server %q: %s: HTTP error (status %d): %s: %w",
			c.config.Name, operation, httpErr.Status, httpErr.Body, err)
	}

	if errors.Is(err, mcpsdk.ErrConnectionClosed) {
		return fmt.Errorf("mcp server %q: %s: connection closed: %w", c.config.Name, operation, err)
	}

	return fmt.Errorf("mcp server %q: %s: %w", c.config.Name, operation, err)
}

// close ends a connected client's session.
func (c *client) close() error {
	err := c.session.Close()
	if err == nil {
		return nil
	}
	if httpErr, ok := errors.AsType[*httpError](err); ok && httpErr.Status == http.StatusMethodNotAllowed {
		c.log.Warn("mcp server close returned 405, treating as successful", "server", c.config.Name)
		return nil
	}
	return c.interpretError("close", err)
}
