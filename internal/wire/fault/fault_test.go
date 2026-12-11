package fault_test

import (
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// TestNetwork_marksATransportFailure: a marked error is ErrNetwork and
// keeps its text and its cause.
func TestNetwork_marksATransportFailure(t *testing.T) {
	t.Parallel()
	cause := errors.New("dial refused")

	marked := fault.Network(cause)

	if !errors.Is(marked, fault.ErrNetwork) || !errors.Is(marked, cause) || marked.Error() != "dial refused" {
		t.Fatalf("Network(%v) = %v", cause, marked)
	}
}
