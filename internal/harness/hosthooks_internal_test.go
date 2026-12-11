package harness

import (
	"errors"
	"reflect"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/session"
)

// TestCredentialHook_anAgentHostWithoutItHasEveryCredentialExpired: a
// credential of an agent host with no credentials hook is expired.
func TestCredentialHook_anAgentHostWithoutItHasEveryCredentialExpired(t *testing.T) {
	t.Parallel()
	// Act
	err := credentialHook(t.Context(), &registry.Registration{}, agenthost.TypeCredentialsGet, agenthost.CredentialsGet{Root: "s1", Name: "mcp:kb"}, new(agenthost.Credential))

	// Assert
	if !errors.Is(err, credential.ErrExpired) {
		t.Fatalf("a read %v; want it expired", err)
	}
}

// TestHostedServers_anAgentsServersHaveTheirSecretHeadersAndRetry: the MCP
// servers an agent lists are its agent host's, with their static headers,
// which travel as the agent host's secrets, and how each one's calls run
// again.
func TestHostedServers_anAgentsServersHaveTheirSecretHeadersAndRetry(t *testing.T) {
	t.Parallel()
	// Arrange
	kb := session.MCPServer{Name: "kb", Type: session.MCPHTTP, URL: "http://kb/mcp", Headers: []session.MCPHeader{{Name: "X-Tenant", Value: "acme"}}}
	reg := &registry.Registration{
		Manifest: agenthost.Manifest{MCP: []agenthost.MCP{
			{Server: agenthost.MCPServer{Name: "kb", Type: kb.Type, URL: kb.URL}, Retry: &agenthost.Retry{Attempts: 2}},
			{Server: agenthost.MCPServer{Name: "crm", Type: session.MCPHTTP, URL: "http://crm/mcp"}},
		}},
		Secrets: agenthost.Secrets{MCP: map[string]agenthost.MCPSecrets{"kb": {Headers: map[string]string{"X-Tenant": "acme"}}}},
	}

	// Act
	servers, retries := hostedServers(reg, agenthost.Agent{Name: "support", MCP: []string{"kb"}})

	// Assert
	if !reflect.DeepEqual(servers, []session.MCPServer{kb}) || len(retries) != 1 || retries["kb"].Attempts != 2 {
		t.Fatalf("servers %+v, retries %+v; want kb with its tenant header, run again twice", servers, retries)
	}
}
