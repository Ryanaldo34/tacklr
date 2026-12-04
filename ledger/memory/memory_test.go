package memory_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/ledgertest"
	"github.com/ryanaldo34/tacklr/ledger/memory"
)

func TestStore(t *testing.T) {
	t.Parallel()
	ledgertest.Run(t, func(*testing.T) ledger.Store { return memory.New() })
}
