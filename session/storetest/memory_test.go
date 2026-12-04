package storetest_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/session/storetest"
)

// TestMemorySecretStorage_meetsTheContract: the memory SecretStorage meets
// the contract every SecretStorage must meet.
func TestMemorySecretStorage_meetsTheContract(t *testing.T) {
	t.Parallel()
	storetest.Secrets(t, func(*testing.T) session.SecretStorage { return session.NewMemorySecretStorage() })
}
