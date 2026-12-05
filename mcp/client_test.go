package mcp

import (
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/session"
)

// TestEnvironment_givesAStdioServerOnlyTheVariablesTheHostAllows: a
// server gets the default host variables, the host variables the client
// names and its own variables over them. A client that inherits the host
// environment gives all of it, plus the server's own variables.
func TestEnvironment_givesAStdioServerOnlyTheVariablesTheHostAllows(t *testing.T) {
	t.Parallel()
	host := []string{"PATH=/bin", "ALLOWED=yes", "SECRET=s", "OWN=host"}
	server := session.MCPServer{Env: []session.MCPEnv{{Name: "OWN", Value: "1"}}}
	for _, tc := range []struct {
		client Client
		want   []string
	}{
		{Client{HostEnv: []string{"ALLOWED"}}, []string{"ALLOWED=yes", "OWN=1", "PATH=/bin"}},
		{Client{InheritHostEnv: true}, []string{"ALLOWED=yes", "OWN=1", "PATH=/bin", "SECRET=s"}},
	} {
		got := tc.client.environment(host, server)

		if !slices.Equal(got, tc.want) {
			t.Errorf("environment from %+v = %v, want %v", tc.client, got, tc.want)
		}
	}
}
