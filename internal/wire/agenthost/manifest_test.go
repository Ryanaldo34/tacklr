package agenthost

import (
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// full is a valid manifest that uses every part of the manifest, and its
// secrets.
func full() (Manifest, Secrets) {
	schema := map[string]any{"type": "object"}
	return Manifest{
		AgentHost: Info{Name: "acme-agents", Version: "1"},
		Models:    []Model{{Name: "main", Provider: "claude", Model: "claude-opus-5-5", Settings: Settings{MaxTokens: 32000, Effort: "high"}}},
		Tools: []Tool{
			{Name: "lookup", Schema: schema},
			{Name: "lookup", Namespace: "crm2", Schema: schema},
			{Name: RunCommand, Schema: schema, Builtin: "sandbox"},
		},
		MCP: []MCP{{Server: MCPServer{Name: "crm", Type: "http", URL: "https://crm.example/mcp"}}},
		Knowledge: &Knowledge{
			Store:      Backend{Kind: "postgres"},
			Graph:      &Backend{Kind: "helixgraph"},
			Embedder:   &Embedder{Model: "text-embedding-3-small", Dimensions: 1536},
			Namespace:  knowledge.Namespace{{Name: "tenant", Value: "acme"}},
			Kinds:      knowledge.KindCatalog{"note": {Kind: "note"}},
			WriteKinds: []string{"note"},
		},
		Sandbox:     true,
		Agents:      []Agent{{Name: "support", Default: true, Model: "main", Tools: []string{"lookup", RunCommand}, MCP: []string{"crm"}, Specialists: []string{"researcher"}}},
		Specialists: []Specialist{{Name: "researcher", Model: "main", Tools: []string{"lookup"}}},
	}, Secrets{
		Providers: map[string]Provider{"claude": {Kind: "anthropic", APIKey: "sk-secret"}},
		Brain:     &BrainSecrets{Store: DSN{DSN: "postgres://db"}, Graph: &DSN{DSN: "http://helix"}, Embedder: &EmbedderSecrets{Endpoint: "https://api.openai.com/v1"}},
		Sandbox:   &SandboxSecrets{Supervisors: []Supervisor{{Address: "sbx-1:7443"}}},
		MCP:       map[string]MCPSecrets{"crm": {Headers: map[string]string{"X-Api-Key": "secret"}}},
	}
}

func TestValidateAcceptsAManifestThatMatchesItsSecrets(t *testing.T) {
	m, s := full()

	err := Validate(m, s)

	require.NoError(t, err)
}

func TestValidateRefusesEachBrokenRuleNamingNoSecret(t *testing.T) {
	cases := []struct {
		name   string
		breaks func(*Manifest, *Secrets)
		err    string
	}{
		{"an agent host without a name", func(m *Manifest, _ *Secrets) { m.AgentHost.Name = "" }, "agent_host.name is required"},
		{"two models of one name", func(m *Manifest, _ *Secrets) { m.Models = append(m.Models, m.Models[0]) }, `models[1]: name "main" is empty or another model's`},
		{"a model without a model id", func(m *Manifest, _ *Secrets) { m.Models[0].Model = "" }, "models[0]: model is required"},
		{"a model whose provider has no secrets", func(_ *Manifest, s *Secrets) { s.Providers = nil }, `models[0]: provider "claude" has no secrets.providers.claude`},
		{"a provider of a kind the engine has no client for", func(_ *Manifest, s *Secrets) {
			s.Providers["claude"] = Provider{Kind: "bedrock", APIKey: "sk-secret"}
		}, `secrets.providers.claude.kind "bedrock" is none of [anthropic openai]`},
		{"an openai setting on an anthropic model", func(m *Manifest, _ *Secrets) { m.Models[0].Settings.ReasoningLevel = "high" }, "models[0]: reasoning_level, reasoning_summary and provider_only are openai settings"},
		{"an anthropic setting on an openai model", func(_ *Manifest, s *Secrets) { s.Providers["claude"] = Provider{Kind: "openai"} }, "models[0]: max_tokens and effort are anthropic settings"},
		{"a negative max_tokens", func(m *Manifest, _ *Secrets) { m.Models[0].Settings.MaxTokens = -1 }, "models[0]: max_tokens -1 is negative"},
		{"an effort the provider does not take", func(m *Manifest, _ *Secrets) { m.Models[0].Settings.Effort = "extreme" }, `models[0]: effort "extreme" is none of [low medium high xhigh max]`},
		{"provider secrets no model uses", func(_ *Manifest, s *Secrets) { s.Providers["spare"] = Provider{Kind: "openai"} }, "secrets.providers.spare is no model's provider"},
		{"an MCP server that is not valid", func(m *Manifest, _ *Secrets) { m.MCP[0].Server.URL = "" }, `mcp[0]: mcp server "crm": valid http(s) URL is required`},
		{"two MCP servers of one name", func(m *Manifest, _ *Secrets) { m.MCP = append(m.MCP, m.MCP[0]) }, `mcp[1]: server name "crm" is another server's`},
		{"MCP secrets of no server", func(_ *Manifest, s *Secrets) { s.MCP["gone"] = MCPSecrets{} }, "secrets.mcp.gone is no MCP server's"},
		{"two tools of one qualified name", func(m *Manifest, _ *Secrets) { m.Tools[1].Namespace = "" }, `tools[1]: name "lookup" is empty or another tool's`},
		{"a tool whose schema is not an object", func(m *Manifest, _ *Secrets) { m.Tools[0].Schema = map[string]any{"type": "string"} }, "tools[0]: lookup's schema is not a JSON Schema object"},
		{"a tool namespace that is an MCP server's name", func(m *Manifest, _ *Secrets) { m.Tools[1].Namespace = "crm" }, `tools[1]: namespace "crm" is an MCP server's name`},
		{"brain secrets without knowledge", func(m *Manifest, _ *Secrets) { m.Knowledge = nil }, "secrets.brain is set without knowledge"},
		{"knowledge without brain secrets", func(_ *Manifest, s *Secrets) { s.Brain = nil }, "knowledge has no secrets.brain"},
		{"a namespace that is not valid", func(m *Manifest, _ *Secrets) { m.Knowledge.Namespace = nil }, "knowledge.namespace: brain: invalid: namespace is required"},
		{"a write kind that is no kind", func(m *Manifest, _ *Secrets) { m.Knowledge.WriteKinds = []string{"memo"} }, `knowledge.write_kinds: "memo" is none of knowledge.kinds`},
		{"a graph without its secret", func(_ *Manifest, s *Secrets) { s.Brain.Graph = nil }, "knowledge.graph and secrets.brain.graph are not both set"},
		{"an embedder without its secret", func(_ *Manifest, s *Secrets) { s.Brain.Embedder = nil }, "knowledge.embedder and secrets.brain.embedder are not both set"},
		{"no agent", func(m *Manifest, s *Secrets) {
			m.Agents, m.Sandbox, s.Sandbox = nil, false, nil
		}, "agents: at least one agent is required"},
		{"two agents of one name", func(m *Manifest, _ *Secrets) {
			m.Agents = append(m.Agents, m.Agents[0])
			m.Agents[1].Default = false
		}, `agents[1]: name "support" is empty or another agent's`},
		{"two default agents", func(m *Manifest, _ *Secrets) {
			m.Agents = append(m.Agents, m.Agents[0])
			m.Agents[1].Name = "sales"
		}, "agents: 2 agents are the default; at most one may be"},
		{"an agent of an unknown model", func(m *Manifest, _ *Secrets) { m.Agents[0].Model = "mini" }, `agents[0]: model "mini" is none of models`},
		{"an agent of an unknown tool", func(m *Manifest, _ *Secrets) { m.Agents[0].Tools = append(m.Agents[0].Tools, "fetch") }, `agents[0]: tool "fetch" is none of tools`},
		{"an agent of an unknown MCP server", func(m *Manifest, _ *Secrets) { m.Agents[0].MCP = []string{"erp"} }, `agents[0]: MCP server "erp" is none of mcp`},
		{"an agent of an unknown specialist", func(m *Manifest, _ *Secrets) { m.Agents[0].Specialists = []string{"coder"} }, `agents[0]: specialist "coder" is none of specialists`},
		{"two specialists of one name", func(m *Manifest, _ *Secrets) { m.Specialists = append(m.Specialists, m.Specialists[0]) }, `specialists[1]: name "researcher" is empty or another specialist's`},
		{"a specialist of an unknown tool", func(m *Manifest, _ *Secrets) { m.Specialists[0].Tools = []string{"lookup2"} }, `specialists[0]: tool "lookup2" is none of tools`},
		{"run_command without sandbox", func(m *Manifest, s *Secrets) { m.Sandbox = false; s.Sandbox = nil }, "sandbox is false, but the run_command built-in is in an agent's or specialist's tools: true"},
		{"sandbox without supervisors", func(_ *Manifest, s *Secrets) { s.Sandbox = nil }, "sandbox has no secrets.sandbox.supervisors"},
		{"sandbox secrets without sandbox", func(m *Manifest, _ *Secrets) {
			m.Agents[0].Tools = []string{"lookup"}
			m.Sandbox = false
		}, "secrets.sandbox is set without sandbox"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m, s := full()
			c.breaks(&m, &s)

			err := Validate(m, s)

			require.EqualError(t, err, c.err)
			require.NotContains(t, err.Error(), "sk-secret")
		})
	}
}

func TestSessionIsTheNamedAgentOrTheDefaultAndTheNamedSpecialist(t *testing.T) {
	m, _ := full()

	agent, asSpecialist, agentErr := m.Session("", "")
	named, _, namedErr := m.Session("support", "researcher")
	_, researcher, researcherErr := m.Session("", "researcher")
	_, _, ghostAgent := m.Session("ghost", "")
	_, _, ghostSpecialist := m.Session("support", "ghost")

	require.NoError(t, errors.Join(agentErr, namedErr, researcherErr))
	require.Equal(t, m.Agents[0], agent)
	require.Equal(t, m.Agents[0], named)
	require.Equal(t, Specialist{Name: "support", Model: "main", Tools: []string{"lookup", RunCommand}, Specialists: []string{"researcher"}}, asSpecialist)
	require.Equal(t, m.Specialists[0], researcher)
	require.EqualError(t, ghostAgent, "agent ghost is not in agent host acme-agents 1")
	require.EqualError(t, ghostSpecialist, "specialist ghost is not in agent host acme-agents 1")
}

func TestValidateLetsAUserToolNamedRunCommandRunWithoutASandbox(t *testing.T) {
	// Arrange
	m, s := full()
	m.Tools[slices.IndexFunc(m.Tools, func(tool Tool) bool { return tool.Name == RunCommand })].Builtin = ""
	m.Sandbox, s.Sandbox = false, nil

	// Act
	err := Validate(m, s)

	// Assert
	require.NoError(t, err)
}
