package session_test

import (
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/session"
)

// TestMCPServer_validateRejectsUnsafeOrIncompleteDefinitions: validation
// refuses a server without a name or a network URL, a header or
// credential name that can inject, and an unknown transport. It accepts a
// whole HTTP server.
func TestMCPServer_validateRejectsUnsafeOrIncompleteDefinitions(t *testing.T) {
	t.Parallel()
	// Arrange
	cases := map[string]session.MCPServer{
		"no name":                  {},
		"no url":                   {Name: "remote"},
		"a non-network url":        {Name: "remote", Type: session.MCPHTTP, URL: "file:///tmp/socket"},
		"a header with CRLF":       {Name: "remote", Type: session.MCPHTTP, URL: "https://example.test", Headers: []session.MCPHeader{{Name: "X-Test\r\nInjected", Value: "x"}}},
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

// TestMCPServer_withTokenPutsTheTokenWhereItsCredentialSays: a server
// gets the token in the header its credential names, as a bearer token in
// Authorization; the server it came from is kept.
func TestMCPServer_withTokenPutsTheTokenWhereItsCredentialSays(t *testing.T) {
	t.Parallel()
	// Arrange
	bearer := session.MCPServer{Name: "kb", Type: session.MCPHTTP, URL: "https://kb.test", Headers: []session.MCPHeader{{Name: "X-Mode", Value: "x"}}, Credential: "authorization"}
	keyed := session.MCPServer{Name: "kb", Type: session.MCPSSE, URL: "https://kb.test", Credential: "X-Api-Key"}

	// Act
	gotBearer, gotKeyed := bearer.WithToken("t"), keyed.WithToken("t")

	// Assert
	if !slices.Equal(gotBearer.Headers, []session.MCPHeader{{Name: "X-Mode", Value: "x"}, {Name: "authorization", Value: "Bearer t"}}) || len(bearer.Headers) != 1 {
		t.Errorf("bearer headers = %+v, the original's %+v; want the token added to a copy", gotBearer.Headers, bearer.Headers)
	}
	if !slices.Equal(gotKeyed.Headers, []session.MCPHeader{{Name: "X-Api-Key", Value: "t"}}) {
		t.Errorf("keyed headers = %+v", gotKeyed.Headers)
	}
}
