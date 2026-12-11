package harness

import (
	"strings"
	"testing"
	"unicode/utf8"
)

// TestCutText_cutsOnARuneBoundaryAndSaysHowToSeeTheRest: a cut ends on
// the rune it would split, and its note says how much is kept and to run a
// narrower command for the rest.
func TestCutText_cutsOnARuneBoundaryAndSaysHowToSeeTheRest(t *testing.T) {
	t.Parallel()
	full := strings.Repeat("─", 10)

	got, kept := cutText(full, 7)

	if kept != 6 || !utf8.ValidString(got) || !strings.HasPrefix(got, "──\n\n") || !strings.Contains(got, "kept the first 6 of 30 bytes") || !strings.HasSuffix(got, "Run a narrower command or query to see the rest.]") {
		t.Fatalf("cutText = %q kept %d, want two runes and the note", got, kept)
	}
}
