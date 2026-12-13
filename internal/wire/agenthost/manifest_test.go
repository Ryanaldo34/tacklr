package agenthost

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// notes is a folder of the agent host's own notes filesystem.
var notes = mount.Binding{Provider: mount.ProviderHost, Params: map[string]string{mount.ParamName: "notes", mount.ParamFilesystem: "notes"}}

// full is a valid manifest that uses every part of the manifest, and its
// secrets.
func full(t *testing.T) (Manifest, Secrets) {
	t.Helper()
	ca := tlstest.NewAuthority(t)
	cert, key := ca.ClientPEM(t)
	schema := map[string]any{"type": "object"}
	return Manifest{
		AgentHost: Info{Name: "acme-agents", Version: "1"},
		Models:    []Model{{Name: "main", Provider: "claude", Model: "claude-opus-5-5", Settings: Settings{MaxTokens: 32000, Effort: "high"}}},
		Tools: []Tool{
			{Name: "lookup", Schema: schema},
			{Name: "lookup", Namespace: "crm2", Schema: schema},
			{Name: "run_command", Schema: schema, Sandbox: true},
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
		HostHooks:   HostHooks{Filesystems: []string{"notes"}},
		Agents:      []Agent{{Name: "support", Default: true, Model: "main", Tools: []string{"lookup", "run_command"}, MCP: []string{"crm"}, Specialists: []string{"researcher"}, Mounts: []mount.Binding{notes}}},
		Specialists: []Specialist{{Name: "researcher", Model: "main", Tools: []string{"lookup"}, Mounts: []mount.Binding{notes}}},
	}, Secrets{
		Providers: map[string]Provider{"claude": {Kind: "anthropic", APIKey: "sk-secret"}},
		Brain:     &BrainSecrets{Store: DSN{DSN: "postgres://db"}, Graph: &DSN{DSN: "http://helix"}, Embedder: &EmbedderSecrets{Endpoint: "https://api.openai.com/v1"}},
		Sandbox: &SandboxSecrets{
			Supervisors: []SandboxServer{{Address: "sbx-1:7443", CA: ca.PEM(), Cert: cert, Key: key}},
			Gateway:     SandboxServer{Address: "gateway:7443", CA: ca.PEM(), Cert: cert, Key: key},
		},
		MCP: map[string]MCPSecrets{"crm": {Headers: map[string]string{"X-Api-Key": "secret"}}},
	}
}

func TestValidateAcceptsAManifestThatMatchesItsSecrets(t *testing.T) {
	m, s := full(t)

	err := Validate(m, s)

	require.NoError(t, err)
}

func TestValidateRefusesEachBrokenRuleNamingNoSecret(t *testing.T) {
	cases := []struct {
		name   string
		breaks func(*Manifest, *Secrets)
		err    string
	}{
		{"an agent host without a name", func(m *Manifest, _ *Secrets) { m.AgentHost.Name = "" }, "the agent host has no name: give it one"},
		{"two models of one name", func(m *Manifest, _ *Secrets) { m.Models = append(m.Models, m.Models[0]) }, `model profile "main" (models[1]) has no name or another profile's: give each profile a name of its own`},
		{"a model without a model id", func(m *Manifest, _ *Secrets) { m.Models[0].Model = "" }, `model profile "main" (models[0]) has no model: set the provider's model id`},
		{"a model whose provider has no secrets", func(_ *Manifest, s *Secrets) { s.Providers = nil }, `model profile "main" (models[0]) has no provider secrets (secrets.providers.claude): give it its provider's kind and key`},
		{"a provider of a kind the engine has no client for", func(_ *Manifest, s *Secrets) {
			s.Providers["claude"] = Provider{Kind: "bedrock", APIKey: "sk-secret"}
		}, `model profile "main" (models[0]): provider kind "bedrock" is none of [anthropic openai]`},
		{"an openai setting on an anthropic model", func(m *Manifest, _ *Secrets) { m.Models[0].Settings.ReasoningLevel = "high" }, `model profile "main" (models[0]) is anthropic: reasoning level, reasoning summary and provider only are openai settings; use effort and max tokens`},
		{"an anthropic setting on an openai model", func(_ *Manifest, s *Secrets) { s.Providers["claude"] = Provider{Kind: "openai"} }, `model profile "main" (models[0]) is openai: max tokens and effort are anthropic settings; use reasoning level and reasoning summary`},
		{"a negative max tokens", func(m *Manifest, _ *Secrets) { m.Models[0].Settings.MaxTokens = -1 }, `model profile "main" (models[0]): max tokens -1 is negative`},
		{"an effort the provider does not take", func(m *Manifest, _ *Secrets) { m.Models[0].Settings.Effort = "extreme" }, `model profile "main" (models[0]): effort "extreme" is none of [low medium high xhigh max]`},
		{"provider secrets no model uses", func(_ *Manifest, s *Secrets) { s.Providers["spare"] = Provider{Kind: "openai"} }, "secrets.providers.spare is no model profile's provider"},
		{"an MCP server that is not valid", func(m *Manifest, _ *Secrets) { m.MCP[0].Server.URL = "" }, `mcp[0]: MCP server "crm": URL "" is no http(s) URL`},
		{"two MCP servers of one name", func(m *Manifest, _ *Secrets) { m.MCP = append(m.MCP, m.MCP[0]) }, `MCP server "crm" (mcp[1]) has another server's name: give each server a name of its own`},
		{"MCP secrets of no server", func(_ *Manifest, s *Secrets) { s.MCP["gone"] = MCPSecrets{} }, "secrets.mcp.gone is no MCP server's"},
		{"two tools of one qualified name", func(m *Manifest, _ *Secrets) { m.Tools[1].Namespace = "" }, `tool "lookup" (tools[1]) has no name or another tool's: rename it, or turn off the built-in of that name`},
		{"a tool whose schema is not an object", func(m *Manifest, _ *Secrets) { m.Tools[0].Schema = map[string]any{"type": "string"} }, `tool "lookup" (tools[0]): its schema is not a JSON Schema object`},
		{"a tool namespace that is an MCP server's name", func(m *Manifest, _ *Secrets) { m.Tools[1].Namespace = "crm" }, `tool "crm__lookup" (tools[1]): its namespace is an MCP server's name: rename the namespace or the server`},
		{"brain secrets without knowledge", func(m *Manifest, _ *Secrets) { m.Knowledge = nil }, "secrets.brain is set without knowledge"},
		{"knowledge without brain secrets", func(_ *Manifest, s *Secrets) { s.Brain = nil }, "knowledge has no secrets.brain"},
		{"a namespace that is not valid", func(m *Manifest, _ *Secrets) { m.Knowledge.Namespace = nil }, "knowledge namespace: brain: invalid: namespace is required"},
		{"a write kind that is no kind", func(m *Manifest, _ *Secrets) { m.Knowledge.WriteKinds = []string{"memo"} }, `knowledge write kind "memo" is none of the knowledge kinds: add it to the kinds`},
		{"a store kind the engine cannot open", func(m *Manifest, _ *Secrets) { m.Knowledge.Store.Kind = "sqlite" }, `knowledge store kind "sqlite" is none of [memory postgres]`},
		{"a graph kind the engine cannot open", func(m *Manifest, _ *Secrets) { m.Knowledge.Graph.Kind = "neo4j" }, `knowledge graph kind "neo4j" is none of [helixgraph memory]`},
		{"a graph without its secret", func(_ *Manifest, s *Secrets) { s.Brain.Graph = nil }, "knowledge.graph and secrets.brain.graph are not both set"},
		{"an embedder without its secret", func(_ *Manifest, s *Secrets) { s.Brain.Embedder = nil }, "knowledge.embedder and secrets.brain.embedder are not both set"},
		{"no agent", func(m *Manifest, _ *Secrets) { m.Agents = nil }, "the agent host has no agents: give it at least one"},
		{"two agents of one name", func(m *Manifest, _ *Secrets) {
			m.Agents = append(m.Agents, m.Agents[0])
			m.Agents[1].Default = false
		}, `agent "support" (agents[1]) has no name or another agent's: give each agent a name of its own`},
		{"two default agents", func(m *Manifest, _ *Secrets) {
			m.Agents = append(m.Agents, m.Agents[0])
			m.Agents[1].Name = "sales"
		}, "2 agents are the default: mark at most one"},
		{"an agent of an unknown model", func(m *Manifest, _ *Secrets) { m.Agents[0].Model = "mini" }, `agent "support" (agents[0]): model profile "mini" is none of the agent host's: name one of its model profiles`},
		{"an agent of an unknown tool", func(m *Manifest, _ *Secrets) { m.Agents[0].Tools = append(m.Agents[0].Tools, "fetch") }, `agent "support" (agents[0]): tool "fetch" is none of the agent host's tools`},
		{"an agent of an unknown MCP server", func(m *Manifest, _ *Secrets) { m.Agents[0].MCP = []string{"erp"} }, `agent "support" (agents[0]): MCP server "erp" is none of the agent host's MCP servers`},
		{"an agent of an unknown specialist", func(m *Manifest, _ *Secrets) { m.Agents[0].Specialists = []string{"coder"} }, `agent "support" (agents[0]): specialist "coder" is none of the agent host's specialists`},
		{"a mount with no name", func(m *Manifest, _ *Secrets) {
			m.Agents[0].Mounts = []mount.Binding{{Provider: mount.ProviderGoogleDrive}}
		}, `agent "support" (agents[0]): mount 0 has no name or another mount's: give each mount a name of its own`},
		{"two mounts of one name", func(m *Manifest, _ *Secrets) { m.Specialists[0].Mounts = []mount.Binding{notes, notes} }, `specialist "researcher" (specialists[0]): mount 1 has no name or another mount's: give each mount a name of its own`},
		{"a mount of a filesystem the agent host has not", func(m *Manifest, _ *Secrets) { m.HostHooks.Filesystems = nil }, `agent "support" (agents[0]): mount "notes" is of filesystem "notes", which is none of the agent host's filesystems` + "\n" +
			`specialist "researcher" (specialists[0]): mount "notes" is of filesystem "notes", which is none of the agent host's filesystems`},
		{"two specialists of one name", func(m *Manifest, _ *Secrets) { m.Specialists = append(m.Specialists, m.Specialists[0]) }, `specialist "researcher" (specialists[1]) has no name or another specialist's: give each specialist a name of its own`},
		{"a specialist of an unknown tool", func(m *Manifest, _ *Secrets) { m.Specialists[0].Tools = []string{"lookup2"} }, `specialist "researcher" (specialists[0]): tool "lookup2" is none of the agent host's tools`},
		{"a sandbox tool without sandbox", func(m *Manifest, s *Secrets) { m.Sandbox = false; s.Sandbox = nil }, "sandbox is false, but a tool uses the sandbox: true"},
		{"sandbox without a sandbox tool", func(m *Manifest, _ *Secrets) { m.Tools[2].Sandbox = false }, "sandbox is true, but a tool uses the sandbox: false"},
		{"a sandbox tool on an agent host with no supervisor", func(_ *Manifest, s *Secrets) { s.Sandbox = nil }, `tool "run_command" (tools[2]) uses the sandbox, but the agent host has none: give it a sandbox supervisor`},
		{"sandbox secrets without sandbox", func(m *Manifest, _ *Secrets) {
			m.Tools[2].Sandbox, m.Sandbox = false, false
		}, "secrets.sandbox is set without sandbox"},
		{"a supervisor and a gateway the engine cannot dial", func(_ *Manifest, s *Secrets) {
			s.Sandbox.Supervisors[0] = SandboxServer{CA: "no certificate", Key: "sk-secret"}
			s.Sandbox.Gateway = SandboxServer{Address: "gateway:7443"}
		}, "sandbox supervisor 0 has no address: set its host:port\n" +
			"sandbox supervisor 0: its cert and key are no PEM certificate and key the engine can dial it with: tls: failed to find any PEM data in certificate input\n" +
			"sandbox supervisor 0: its CA holds no PEM certificate to verify it with\n" +
			"sandbox gateway: its cert and key are no PEM certificate and key the engine can dial it with: tls: failed to find any PEM data in certificate input\n" +
			"sandbox gateway: its CA holds no PEM certificate to verify it with"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m, s := full(t)
			c.breaks(&m, &s)

			err := Validate(m, s)

			require.EqualError(t, err, c.err)
			require.NotContains(t, err.Error(), "sk-secret")
		})
	}
}

func TestSessionIsTheNamedAgentOrTheDefaultAndTheNamedSpecialist(t *testing.T) {
	m, _ := full(t)

	agent, asSpecialist, agentErr := m.Session("", "")
	named, _, namedErr := m.Session("support", "researcher")
	_, researcher, researcherErr := m.Session("", "researcher")
	_, _, ghostAgent := m.Session("ghost", "")
	_, _, ghostSpecialist := m.Session("support", "ghost")

	require.NoError(t, errors.Join(agentErr, namedErr, researcherErr))
	require.Equal(t, m.Agents[0], agent)
	require.Equal(t, m.Agents[0], named)
	require.Equal(t, Specialist{Name: "support", Model: "main", Tools: []string{"lookup", "run_command"}, Specialists: []string{"researcher"}, Mounts: []mount.Binding{notes}}, asSpecialist)
	require.Equal(t, m.Specialists[0], researcher)
	require.EqualError(t, ghostAgent, "agent ghost is not in agent host acme-agents 1")
	require.EqualError(t, ghostSpecialist, "specialist ghost is not in agent host acme-agents 1")
}
