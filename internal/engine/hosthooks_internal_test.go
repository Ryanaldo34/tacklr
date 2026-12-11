package engine

import (
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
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
