package mcp

import (
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/session"
)

// TestEnvironment_givesAStdioServerOnlyTheVariablesItsPolicyAllows: a
// server gets the default host variables, the host variables it names and
// its own variables over them, with each malformed name of its own left
// out. A server that inherits the host environment gets all of it, plus
// its own variables.
func TestEnvironment_givesAStdioServerOnlyTheVariablesItsPolicyAllows(t *testing.T) {
	t.Parallel()
	host := []string{"PATH=/bin", "ALLOWED=yes", "SECRET=s", "OWN=host"}
	own := []session.MCPEnv{{Name: "", Value: "x"}, {Name: "A=B", Value: "x"}, {Name: "OWN", Value: "1"}}
	for _, tc := range []struct {
		config session.MCPServer
		want   []string
	}{
		{session.MCPServer{HostEnv: []string{"ALLOWED", "", "BAD=NAME"}, Env: own}, []string{"ALLOWED=yes", "OWN=1", "PATH=/bin"}},
		{session.MCPServer{InheritHostEnv: true, Env: own}, []string{"ALLOWED=yes", "OWN=1", "PATH=/bin", "SECRET=s"}},
	} {
		got := environment(host, tc.config)

		if !slices.Equal(got, tc.want) {
			t.Errorf("environment of %+v = %v, want %v", tc.config, got, tc.want)
		}
	}
}
