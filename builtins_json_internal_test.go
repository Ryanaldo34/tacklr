package tacklr

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/internal/builtins"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/skills"
)

func TestBuiltinsJSONPromptJoinsToTheHarnessSystemPrompt(t *testing.T) {
	data := builtins.Load()
	eng, err := brain.NewEngine(brain.NewMemoryStore())
	require.NoError(t, err)
	catalog := []skills.Summary{{Name: "review", Description: "Review a diff"}}
	specs := []*Specialist{{Name: "researcher", Description: "Deep research"}, {Name: "coder"}}
	cases := []struct {
		name    string
		opts    AgentOptions
		catalog []skills.Summary
	}{
		{"a bare agent", AgentOptions{}, nil},
		{"an agent with everything", AgentOptions{Brain: eng, Specialists: specs, SystemPrompt: "Answer in French."}, catalog},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			on := map[string]bool{"plan": true, "knowledge": c.opts.Brain != nil, "specialists": len(c.opts.Specialists) > 0, "skills": len(c.catalog) > 0}
			values := map[string]string{"instructions": c.opts.SystemPrompt, "specialists": specialistList(c.opts.Specialists)}
			if len(c.catalog) > 0 {
				values["skills"] = skills.Catalog(c.catalog)
			}

			prompt := agenthost.Join(data.Prompt(on, values))

			require.Equal(t, systemPrompt(c.opts, c.catalog), prompt)
		})
	}
}

func TestBuiltinsJSONToolsAreTheHarnessDefinitions(t *testing.T) {
	data := builtins.Load()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithGraph(brain.NewMemoryGraph(brain.MemoryGraphOptions{})))
	require.NoError(t, err)
	tools := append([]*Tool{newCreatePlanTool(), newEditPlanTool(), newCompleteTodoTool(), newListPlanTool(), askUserTool(), spawnTool(), listChildrenTool(), cancelChildTool(), skillTool(nil)},
		newBrainTools(eng, brain.Scope{}, "s", nil)...)

	for _, tool := range tools {
		def := data.Tools[tool.name]
		schema, _ := json.Marshal(tool.parameters)
		want, _ := json.Marshal(def.Schema)
		require.Equal(t, tool.displayName, def.Title, tool.name)
		require.Equal(t, tool.description, def.Description, tool.name)
		require.Equal(t, string(tool.category), def.Category, tool.name)
		require.Equal(t, int(tool.timeout.Milliseconds()), def.TimeoutMS, tool.name)
		require.Equal(t, !tool.alone, def.Parallel, tool.name)
		require.Equal(t, tool.strict, def.Strict, tool.name)
		require.Equal(t, tool.access.Allows(ReadPermission), slices.Contains(def.Access, "read"), tool.name)
		require.Equal(t, tool.access.Allows(WritePermission), slices.Contains(def.Access, "write"), tool.name)
		require.JSONEq(t, string(want), string(schema), tool.name)
	}
}
