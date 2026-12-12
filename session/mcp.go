package session

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
)

// MCP transports for MCPServer.Type.
const (
	// MCPHTTP connects to a remote MCP server over streamable HTTP. It is
	// the default when Type is empty.
	MCPHTTP = "http"
	// MCPSSE connects to a remote MCP server over server-sent events.
	// Deprecated by the MCP spec; prefer MCPHTTP.
	MCPSSE = "sse"
)

// MCPHeader is a single HTTP header sent with requests to an HTTP-based MCP
// server.
type MCPHeader struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// MCPServer is a remote MCP server at URL whose tools a session's model
// calls: one an agent host serves its agents (tacklr.HostedMCP), or one a
// session's creator names (Create.MCPServers). The engine connects it.
type MCPServer struct {
	// Name is a human-readable identifier for the server. It is used as the
	// tool namespace so that tools from this server are grouped together and
	// disambiguated from the agent host's tools and other servers' tools.
	Name string `json:"name"`

	// Type selects the MCP transport: MCPHTTP ("http", the default when
	// empty) or MCPSSE ("sse").
	Type string `json:"type,omitempty"`

	// URL is the server's http(s) endpoint.
	URL string `json:"url,omitempty"`

	// Headers are HTTP headers included in requests to the server. A
	// session's own servers (Create.MCPServers) are logged with it, so
	// their headers hold no secret (Credential); an agent host's
	// (tacklr.HostedMCP) are secrets the engine keeps for its
	// registration.
	Headers []MCPHeader `json:"headers,omitempty"`

	// Credential, when set, is where the token of the server's credential
	// goes, which the agent host's Credentials give by the name
	// MCPCredential(Name) when the engine connects: the header it goes
	// in, where Authorization gets "Bearer <token>".
	Credential string `json:"credential,omitempty"`
}

// MCPCredential is the name of the credential of MCP server server in the
// agent host's Credentials (tacklr.AgentHost.Credentials): mcp:<server>.
func MCPCredential(server string) string { return "mcp:" + server }

// WithToken is c with token in the header its Credential names, where
// Authorization gets "Bearer <token>". c is not modified.
func (c MCPServer) WithToken(token string) MCPServer {
	if strings.EqualFold(c.Credential, "Authorization") {
		token = "Bearer " + token
	}
	c.Headers = append(slices.Clone(c.Headers), MCPHeader{Name: c.Credential, Value: token})
	return c
}

// Validate rejects a server without a name or an http(s) URL, an unknown
// transport and unsafe header or credential names, naming the field to
// fix.
func (c MCPServer) Validate() error {
	if strings.TrimSpace(c.Name) == "" {
		return errors.New("MCP server: Name is required")
	}
	if c.Type != "" && c.Type != MCPHTTP && c.Type != MCPSSE {
		return fmt.Errorf("MCP server %q: Type %q is none of %s, %s", c.Name, c.Type, MCPHTTP, MCPSSE)
	}
	parsed, err := url.Parse(c.URL)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return fmt.Errorf("MCP server %q: URL %q is no http(s) URL", c.Name, c.URL)
	}
	if strings.ContainsAny(c.Credential, "=\r\n") {
		return fmt.Errorf("MCP server %q: Credential %q is no HTTP header name", c.Name, c.Credential)
	}
	for _, header := range c.Headers {
		if strings.TrimSpace(header.Name) == "" || strings.ContainsAny(header.Name, "\r\n") ||
			strings.ContainsAny(header.Value, "\r\n") {
			return fmt.Errorf("MCP server %q: Headers: %q is no valid HTTP header", c.Name, header.Name)
		}
	}
	return nil
}
