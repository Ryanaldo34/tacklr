// Package mcp connects the engine to MCP servers with the official MCP Go
// SDK.
package mcp

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"

	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/session"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Tool is one tool an MCP server offers.
type Tool struct {
	// Server is the name of the server, the tool's namespace.
	Server      string
	Name        string
	Description string
	// Schema is the tool's JSON Schema for its arguments.
	Schema map[string]any
	// Call runs the tool on the server with the arguments the model sent,
	// as JSON, and returns its text result.
	Call func(ctx context.Context, args json.RawMessage) (string, error)
}

// Connect connects to the servers at once, over streamable HTTP or SSE,
// and returns their tools, sorted by name per server, in the servers'
// order, and a func that closes the connections and returns the errors
// of those that failed to close. It fails with the error of each server
// that failed to connect or to list its tools, once it closed the others.
func Connect(ctx context.Context, servers []session.MCPServer) ([]Tool, func() error, error) {
	clients := make([]*client, len(servers))
	found := make([][]Tool, len(servers))
	errs := make([]error, len(servers))
	var wg sync.WaitGroup
	for i, cfg := range servers {
		wg.Go(func() {
			c := &client{config: cfg}
			if errs[i] = c.connect(ctx); errs[i] != nil {
				return
			}
			clients[i] = c
			found[i], errs[i] = c.tools(ctx)
		})
	}
	wg.Wait()
	closeAll := func() error {
		var errs []error
		for _, c := range clients {
			if c != nil {
				errs = append(errs, c.close())
			}
		}
		return errors.Join(errs...)
	}
	if err := errors.Join(errs...); err != nil {
		_ = closeAll()
		return nil, nil, err
	}
	return slices.Concat(found...), closeAll, nil
}

// tools lists the tools on a connected client, sorted by name.
func (c *client) tools(ctx context.Context) ([]Tool, error) {
	var all []*mcpsdk.Tool
	err := c.traced(ctx, "tools/list", "", func(ctx context.Context) error {
		for t, err := range c.session.Tools(ctx, nil) {
			if err != nil {
				return c.fail("list tools", err)
			}
			all = append(all, t)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slog.InfoContext(ctx, "discovered MCP tools", "area", telemetry.AreaHarness, "server", c.config.Name, "count", len(all))
	slices.SortFunc(all, func(a, b *mcpsdk.Tool) int { return strings.Compare(a.Name, b.Name) })
	out := make([]Tool, 0, len(all))
	for _, t := range all {
		schema, _ := t.InputSchema.(map[string]any)
		out = append(out, Tool{
			Server:      c.config.Name,
			Name:        t.Name,
			Description: cmp.Or(t.Description, t.Title),
			Schema:      schema,
			Call: func(ctx context.Context, args json.RawMessage) (string, error) {
				return c.callTool(ctx, t.Name, args)
			},
		})
	}
	return out, nil
}
