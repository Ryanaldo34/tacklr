package session

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"
)

// MCP transports for MCPServer.Type.
const (
	// MCPStdio launches the MCP server as a subprocess and communicates
	// over stdin/stdout. It is the default when Type is empty.
	MCPStdio = "stdio"
	// MCPHTTP connects to a remote MCP server over streamable HTTP.
	MCPHTTP = "http"
	// MCPSSE connects to a remote MCP server over server-sent events.
	// Deprecated by the MCP spec; prefer MCPHTTP.
	MCPSSE = "sse"
)

// MCPEnv is a single environment variable for a stdio MCP server.
type MCPEnv struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// MCPHeader is a single HTTP header sent with requests to an HTTP-based MCP
// server.
type MCPHeader struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// MCPClient connects a harness to its MCP servers. Package mcp is the
// implementation; a harness with MCP servers requires one.
type MCPClient interface {
	// Connect connects to the servers and returns their tools, and a
	// func that closes the connections and returns the errors of those
	// that failed to close. It fails with the error of each server that
	// failed to connect or to list its tools, once it closed the others.
	Connect(ctx context.Context, servers []MCPServer) ([]MCPTool, func() error, error)
}

// MCPTool is one tool an MCP server offers.
type MCPTool struct {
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

// MCPServer is one MCP server a session connects to, which the session's
// creator or a prompt names. A stdio server sets Command/Args/Env with no
// Type, while HTTP and SSE servers set Type plus URL/Headers. The harness
// connects through AgentOptions.MCP.
type MCPServer struct {
	// Name is a human-readable identifier for the server. It is used as the
	// tool namespace so that tools from this server are grouped together and
	// disambiguated from tools provided by other servers or the harness itself.
	Name string `json:"name"`

	// Type selects the MCP transport: MCPHTTP ("http") or
	// MCPSSE ("sse"). When empty or MCPStdio ("stdio"), the
	// server is launched as a subprocess over stdio.
	Type string `json:"type,omitempty"`

	// Command is the path to the MCP server executable (stdio transport).
	Command string `json:"command,omitempty"`

	// Args are command-line arguments passed to the server (stdio transport).
	Args []string `json:"args,omitempty"`

	// Env are explicit environment variables set when launching the server.
	// Host process variables are inherited only as the host's MCP client
	// allows. They are logged with the session: no secret goes here
	// (Credential).
	Env []MCPEnv `json:"env,omitempty"`

	// URL is the endpoint URL (http and sse transports).
	URL string `json:"url,omitempty"`

	// Headers are HTTP headers included in requests to the server (http and
	// sse transports). They are logged with the session like Env.
	Headers []MCPHeader `json:"headers,omitempty"`

	// Credential, when set, is where the token of the server's credential
	// goes, which the host's Credentials gives by the name
	// MCPCredential(Name) when the harness connects: the environment
	// variable of a stdio server, or the header of an http or sse one,
	// where Authorization gets "Bearer <token>".
	Credential string `json:"credential,omitempty"`
}

// MCPCredential is the name of the credential of MCP server server in the
// host's Credentials: mcp:<server>.
func MCPCredential(server string) string { return "mcp:" + server }

// WithToken is c with token where its Credential says: in its
// environment for a stdio server, else in its headers, where
// Authorization gets "Bearer <token>". c is not modified.
func (c MCPServer) WithToken(token string) MCPServer {
	if c.Type == "" || c.Type == MCPStdio {
		c.Env = append(slices.Clone(c.Env), MCPEnv{Name: c.Credential, Value: token})
		return c
	}
	if strings.EqualFold(c.Credential, "Authorization") {
		token = "Bearer " + token
	}
	c.Headers = append(slices.Clone(c.Headers), MCPHeader{Name: c.Credential, Value: token})
	return c
}

// Validate rejects incomplete transports and unsafe environment/header names.
func (c MCPServer) Validate() error {
	if strings.TrimSpace(c.Name) == "" {
		return fmt.Errorf("mcp: server name is required")
	}
	switch c.Type {
	case "", MCPStdio:
		if strings.TrimSpace(c.Command) == "" {
			return fmt.Errorf("mcp server %q: command is required for stdio transport", c.Name)
		}
	case MCPHTTP, MCPSSE:
		parsed, err := url.Parse(c.URL)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return fmt.Errorf("mcp server %q: valid http(s) URL is required", c.Name)
		}
	default:
		return fmt.Errorf("mcp server %q: unsupported transport %q", c.Name, c.Type)
	}
	for _, env := range c.Env {
		if strings.TrimSpace(env.Name) == "" || strings.ContainsAny(env.Name, "=\r\n") {
			return fmt.Errorf("mcp server %q: invalid environment variable name", c.Name)
		}
	}
	if strings.ContainsAny(c.Credential, "=\r\n") {
		return fmt.Errorf("mcp server %q: invalid credential name", c.Name)
	}
	for _, header := range c.Headers {
		if strings.TrimSpace(header.Name) == "" || strings.ContainsAny(header.Name, "\r\n") ||
			strings.ContainsAny(header.Value, "\r\n") {
			return fmt.Errorf("mcp server %q: invalid HTTP header", c.Name)
		}
	}
	return nil
}
