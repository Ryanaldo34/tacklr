package session_test

import (
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/session"
)

// TestMCPServer_validateRejectsUnsafeOrIncompleteDefinitions: validation
// refuses a server without a name, a command or a network URL, a header,
// env or credential name that can inject, and an unknown transport. It accepts a whole
// HTTP server.
func TestMCPServer_validateRejectsUnsafeOrIncompleteDefinitions(t *testing.T) {
	t.Parallel()
	// Arrange
	cases := map[string]session.MCPServer{
		"no name":                  {},
		"stdio without command":    {Name: "stdio"},
		"a non-network url":        {Name: "remote", Type: session.MCPHTTP, URL: "file:///tmp/socket"},
		"a header with CRLF":       {Name: "remote", Type: session.MCPHTTP, URL: "https://example.test", Headers: []session.MCPHeader{{Name: "X-Test\r\nInjected", Value: "x"}}},
		"an env name with =":       {Name: "stdio", Command: "server", Env: []session.MCPEnv{{Name: "BAD=NAME", Value: "x"}}},
		"an unsupported transport": {Name: "remote", Type: "websocket", URL: "https://example.test"},
		"a credential with CRLF":   {Name: "remote", Type: session.MCPHTTP, URL: "https://example.test", Credential: "Authorization\r\nX"},
	}

	// Act and assert
	for name, config := range cases {
		if err := config.Validate(); err == nil {
			t.Errorf("%s was accepted: %#v", name, config)
		}
	}
	if err := (session.MCPServer{Name: "remote", Type: session.MCPHTTP, URL: "https://example.test"}).Validate(); err != nil {
		t.Fatal(err)
	}
}

// TestMCPServer_withTokenPutsTheTokenWhereItsCredentialSays: a stdio
// server gets the token in its environment, an http one in its header, as
// a bearer token in Authorization; the server it came from is kept.
func TestMCPServer_withTokenPutsTheTokenWhereItsCredentialSays(t *testing.T) {
	t.Parallel()
	// Arrange
	stdio := session.MCPServer{Name: "local", Command: "server", Env: []session.MCPEnv{{Name: "MODE", Value: "x"}}, Credential: "API_KEY"}
	bearer := session.MCPServer{Name: "kb", Type: session.MCPHTTP, URL: "https://kb.test", Credential: "authorization"}
	keyed := session.MCPServer{Name: "kb", Type: session.MCPSSE, URL: "https://kb.test", Credential: "X-Api-Key"}

	// Act
	gotStdio, gotBearer, gotKeyed := stdio.WithToken("t"), bearer.WithToken("t"), keyed.WithToken("t")

	// Assert
	if !slices.Equal(gotStdio.Env, []session.MCPEnv{{Name: "MODE", Value: "x"}, {Name: "API_KEY", Value: "t"}}) || len(stdio.Env) != 1 {
		t.Errorf("stdio env = %+v, the original's %+v; want the token added to a copy", gotStdio.Env, stdio.Env)
	}
	if !slices.Equal(gotBearer.Headers, []session.MCPHeader{{Name: "authorization", Value: "Bearer t"}}) {
		t.Errorf("bearer headers = %+v", gotBearer.Headers)
	}
	if !slices.Equal(gotKeyed.Headers, []session.MCPHeader{{Name: "X-Api-Key", Value: "t"}}) {
		t.Errorf("keyed headers = %+v", gotKeyed.Headers)
	}
}

// TestMCPCredential_namesTheServersCredential: an MCP server's credential
// is mcp:<server> in the host's Credentials.
func TestMCPCredential_namesTheServersCredential(t *testing.T) {
	t.Parallel()
	// Act
	name := session.MCPCredential("kb")

	// Assert
	if name != "mcp:kb" {
		t.Fatalf("name = %q, want mcp:kb", name)
	}
}
