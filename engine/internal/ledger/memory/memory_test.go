package memory_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/ledgertest"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/memory"
)

func TestStore(t *testing.T) {
	t.Parallel()
	ledgertest.Run(t, func(*testing.T) ledger.Store { return memory.New() })
}
