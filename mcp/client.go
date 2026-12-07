package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os/exec"
	"runtime/debug"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"

	mcpjsonrpc "github.com/modelcontextprotocol/go-sdk/jsonrpc"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// The attributes of an MCP request's span.
const (
	attrMethod = "mcp.method.name"
	attrServer = "tacklr.mcp.server"
)

// implementation is the client as it introduces itself to a server:
// tacklr, at the version of its module the binary links.
var implementation = func() *mcpsdk.Implementation {
	info, _ := debug.ReadBuildInfo()
	modules := append([]*debug.Module{&info.Main}, info.Deps...)
	i := slices.IndexFunc(modules, func(m *debug.Module) bool { return m.Path == "github.com/ryanaldo34/tacklr" })
	return &mcpsdk.Implementation{Name: "tacklr", Version: modules[i].Version}
}()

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
	return c.traced(ctx, "initialize", "", func(ctx context.Context) error {
		s, err := mcpsdk.NewClient(implementation, nil).Connect(ctx, transport, nil)
		if err != nil {
			return c.fail("connect", err)
		}
		c.session = s
		return nil
	})
}

// traced runs fn, request method of the server about target (a tool, or
// none), in its client span.
func (c *client) traced(ctx context.Context, method, target string, fn func(ctx context.Context) error) error {
	attrs := []attribute.KeyValue{attribute.String(attrMethod, method), attribute.String(attrServer, c.config.Name)}
	if target != "" {
		attrs = append(attrs, attribute.String(telemetry.AttrGenAIToolName, target))
	}
	ctx, span := telemetry.Tracer().Start(ctx, telemetry.SpanName(method, target), trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
	defer span.End()
	err := fn(ctx)
	if err != nil {
		span.SetAttributes(attribute.String(telemetry.AttrErrorType, telemetry.ErrorClassOther))
		span.SetStatus(codes.Error, telemetry.ErrorClassOther)
	}
	return err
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
func (c *client) callTool(ctx context.Context, name string, raw json.RawMessage) (text string, err error) {
	op := fmt.Sprintf("call tool %q", name)
	err = c.traced(ctx, "tools/call", name, func(ctx context.Context) error {
		var args map[string]any
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &args); err != nil {
				return c.fail(op, fmt.Errorf("arguments are not a JSON object: %w", err))
			}
		}
		res, err := c.session.CallTool(ctx, &mcpsdk.CallToolParams{Name: name, Arguments: args})
		if err != nil {
			return c.fail(op, err)
		}
		var texts []string
		for _, content := range res.Content {
			if tc, ok := content.(*mcpsdk.TextContent); ok {
				texts = append(texts, tc.Text)
			}
		}
		if res.IsError {
			return c.fail(op, errors.New(strings.Join(texts, "; ")))
		}
		text = strings.Join(texts, "")
		if text == "" && res.StructuredContent != nil {
			b, _ := json.Marshal(res.StructuredContent)
			text = string(b)
		}
		return nil
	})
	return text, err
}

// fail is err of operation op on the server: a JSON-RPC error with its
// code and data.
func (c *client) fail(op string, err error) error {
	if rpc, ok := errors.AsType[*mcpjsonrpc.Error](err); ok {
		err = fmt.Errorf("JSON-RPC error %d %s: %w", rpc.Code, rpc.Data, err)
	}
	return fmt.Errorf("mcp server %q: %s: %w", c.config.Name, op, err)
}

// close ends the client's session.
func (c *client) close() error {
	if err := c.session.Close(); err != nil {
		return c.fail("close", err)
	}
	return nil
}
