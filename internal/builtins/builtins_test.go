package builtins

import (
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoadGivesEveryToolAndSectionItsDefinition(t *testing.T) {
	d := Load()

	for name, g := range d.Groups {
		for _, tool := range g.Tools {
			require.Contains(t, d.Tools, tool, "group %s", name)
		}
		for _, s := range g.Sections {
			require.Contains(t, d.Sections, s, "group %s", name)
		}
	}
	require.ElementsMatch(t, d.Order, slices.Collect(maps.Keys(d.Sections)))
	for name, tool := range d.Tools {
		properties, _ := tool.Schema["properties"].(map[string]any)
		require.Equal(t, "object", tool.Schema["type"], name)
		require.Equal(t, false, tool.Schema["additionalProperties"], name)
		require.ElementsMatch(t, slices.Collect(maps.Keys(properties)), tool.Schema["required"], name)
	}
}
