package engine

import (
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// TestHostCredentials_anAgentHostWithoutTheHookHasEveryCredentialExpired:
// a credential of an agent host with no credentials hook is expired.
func TestHostCredentials_anAgentHostWithoutTheHookHasEveryCredentialExpired(t *testing.T) {
	t.Parallel()
	// Arrange
	reg := registry.New(registry.Config{AgentHosts: []string{registrytest.ID}})
	if _, err := registrytest.Register(t, reg, registrytest.Manifest(), registrytest.Secrets(""), registrytest.Tools{}.Serve); err != nil {
		t.Fatal(err)
	}

	// Act
	_, err := hostCredentials{Registry: reg}.Get(t.Context(), "s1", "mcp:kb")

	// Assert
	if !errors.Is(err, fault.ErrAuthExpired) {
		t.Fatalf("a read %v; want it expired", err)
	}
}
