package mcp

import (
	"net/http"

	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/session"
)

// headerTransport sets the server's headers on each request.
type headerTransport struct {
	base    http.RoundTripper
	headers []session.MCPHeader
}

func (t *headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	for _, h := range t.headers {
		req.Header.Set(h.Name, h.Value)
	}
	return t.base.RoundTrip(req)
}

// buildHTTPClient is the client of an MCP server over HTTP: its requests
// carry the server's headers and the trace context of the tool call, so
// the MCP server continues the turn's trace.
func buildHTTPClient(cfg session.MCPServer) *http.Client {
	return &http.Client{
		Transport: &headerTransport{
			base:    telemetry.Transport(http.DefaultTransport),
			headers: cfg.Headers,
		},
	}
}
