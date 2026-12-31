package message_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/message"
)

// TestSplitQualified_givesBackTheNamesOfAQualifiedName: the name a model
// calls a tool by splits into the namespace and name it was made from.
func TestSplitQualified_givesBackTheNamesOfAQualifiedName(t *testing.T) {
	t.Parallel()
	for _, want := range [][2]string{{"crm", "lookup"}, {"", "lookup"}} {
		namespace, name := message.SplitQualified(message.QualifiedName(want[0], want[1]))

		if got := [2]string{namespace, name}; got != want {
			t.Errorf("split = %q, want %q", got, want)
		}
	}
}
