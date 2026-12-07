// Package mcp connects a harness to MCP servers with the official MCP Go
// SDK. It is a leaf package, so a harness that does not use MCP does not
// link the SDK.
package mcp

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Client is the session.MCPClient that connects with the official MCP Go
// SDK, over stdio, streamable HTTP or SSE. Set AgentOptions.MCP to Client{}.
// It is the host's: its fields are trusted, and no session sets them.
type Client struct {
	// HostEnv names the host environment variables each stdio server
	// inherits, beside HOME, LANG, LC_ALL, PATH and TMPDIR.
	HostEnv []string
	// InheritHostEnv gives each stdio server the host's whole
	// environment.
	InheritHostEnv bool
}

// Connect implements session.MCPClient: it connects to the servers at
// once and returns their tools, sorted by name per server, in the
// servers' order.
func (m Client) Connect(ctx context.Context, servers []session.MCPServer) ([]session.MCPTool, func() error, error) {
	clients := make([]*client, len(servers))
	found := make([][]session.MCPTool, len(servers))
	errs := make([]error, len(servers))
	var wg sync.WaitGroup
	for i, cfg := range servers {
		wg.Go(func() {
			c := &client{config: cfg}
			if errs[i] = c.connect(ctx, m.environment(os.Environ(), cfg)); errs[i] != nil {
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
func (c *client) tools(ctx context.Context) ([]session.MCPTool, error) {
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
	out := make([]session.MCPTool, 0, len(all))
	for _, t := range all {
		schema, _ := t.InputSchema.(map[string]any)
		out = append(out, session.MCPTool{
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
