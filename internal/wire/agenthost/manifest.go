package agenthost

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// Manifest is what an agent host serves: its agents, specialists, models, tools,
// MCP servers, knowledge and sandbox use, and the host hooks it implements.
// It holds no secret.
type Manifest struct {
	AgentHost   Info         `json:"agent_host"`
	Models      []Model      `json:"models"`
	Tools       []Tool       `json:"tools"`
	MCP         []MCP        `json:"mcp,omitempty"`
	Knowledge   *Knowledge   `json:"knowledge,omitempty"`
	Sandbox     bool         `json:"sandbox,omitempty"`
	Agents      []Agent      `json:"agents"`
	Specialists []Specialist `json:"specialists,omitempty"`
	HostHooks   HostHooks    `json:"host_hooks"`
}

// Info names the agent host and its version.
type Info struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// Model is a model profile: the provider profile of Secrets.Providers it
// runs on, the provider's model id, its context window in tokens (zero:
// the model's reported one), the settings of its requests and how a
// request runs again when it fails.
type Model struct {
	Name     string   `json:"name"`
	Provider string   `json:"provider"`
	Model    string   `json:"model"`
	Window   int      `json:"window,omitempty"`
	Settings Settings `json:"settings,omitzero"`
	Retry    *Retry   `json:"retry,omitempty"`
}

// Settings are the settings of a model's requests; empty is the
// provider's default. MaxTokens (each response's limit) and Effort
// (output_config.effort: low, medium, high, xhigh or max) are an
// anthropic model's; ReasoningLevel (reasoning.effort: low, medium or
// high), ReasoningSummary (reasoning.summary: auto, concise or detailed;
// auto when a level is set) and ProviderOnly (the OpenRouter provider
// slugs routing is pinned to) are an openai model's.
type Settings struct {
	MaxTokens        int      `json:"max_tokens,omitempty"`
	Effort           string   `json:"effort,omitempty"`
	ReasoningLevel   string   `json:"reasoning_level,omitempty"`
	ReasoningSummary string   `json:"reasoning_summary,omitempty"`
	ProviderOnly     []string `json:"provider_only,omitempty"`
}

// Retry is how a failed operation runs again: at most Attempts times,
// waiting BackoffMS after the first failure and doubling up to
// MaxBackoffMS, each attempt bounded by TimeoutMS. RetryOn are the error
// kinds that run it again and FailOn the ones that fail a side effect's
// call; absent is the default, and an empty list is none.
type Retry struct {
	Attempts     int      `json:"attempts,omitempty"`
	BackoffMS    int      `json:"backoff_ms,omitempty"`
	MaxBackoffMS int      `json:"max_backoff_ms,omitempty"`
	TimeoutMS    int      `json:"timeout_ms,omitempty"`
	RetryOn      []string `json:"retry_on,omitzero"`
	FailOn       []string `json:"fail_on,omitzero"`
}

// Tool is one tool the agent host serves, a built-in or the user's. Builtin
// names its built-in group, empty for a user tool. Title is the call's
// title for clients, with {param} filled from the call's arguments.
type Tool struct {
	Name        string         `json:"name"`
	Namespace   string         `json:"namespace,omitempty"`
	Title       string         `json:"title,omitempty"`
	Description string         `json:"description"`
	Category    string         `json:"category,omitempty"`
	Access      []string       `json:"access"`
	TimeoutMS   int            `json:"timeout_ms,omitempty"`
	Parallel    bool           `json:"parallel"`
	Strict      bool           `json:"strict"`
	Schema      map[string]any `json:"schema"`
	Middleware  Middleware     `json:"middleware"`
	Builtin     string         `json:"builtin,omitempty"`
}

// QualifiedName is the name the model calls the tool by.
func (t Tool) QualifiedName() string { return message.QualifiedName(t.Namespace, t.Name) }

// DefaultAgent is the agent a session runs when it names none: the one
// marked default, else the first.
func (m Manifest) DefaultAgent() Agent {
	return m.Agents[max(slices.IndexFunc(m.Agents, func(a Agent) bool { return a.Default }), 0)]
}

// Session is what a session of m's agent of that name runs (m's default
// agent for an empty name): the agent, and the agent as a Specialist, or
// m's specialist of that name when specialist is set. It fails naming the
// agent host when m has no such agent or specialist.
func (m Manifest) Session(agent, specialist string) (Agent, Specialist, error) {
	a := m.DefaultAgent()
	if agent != "" {
		i := slices.IndexFunc(m.Agents, func(a Agent) bool { return a.Name == agent })
		if i < 0 {
			return Agent{}, Specialist{}, fmt.Errorf("agent %s is not in agent host %s %s", agent, m.AgentHost.Name, m.AgentHost.Version)
		}
		a = m.Agents[i]
	}
	if specialist == "" {
		return a, Specialist{Name: a.Name, Model: a.Model, Prompt: a.Prompt, Tools: a.Tools, Specialists: a.Specialists}, nil
	}
	i := slices.IndexFunc(m.Specialists, func(s Specialist) bool { return s.Name == specialist })
	if i < 0 {
		return Agent{}, Specialist{}, fmt.Errorf("specialist %s is not in agent host %s %s", specialist, m.AgentHost.Name, m.AgentHost.Version)
	}
	return a, m.Specialists[i], nil
}

// Middleware says whether the engine asks the agent host to run middleware
// before and after a tool's calls.
type Middleware struct {
	Before bool `json:"before"`
	After  bool `json:"after"`
}

// MCP is one MCP server the engine connects for the agent host's agents, with
// how its tools' calls run again.
type MCP struct {
	Server MCPServer `json:"server"`
	Retry  *Retry    `json:"retry,omitempty"`
}

// Config is the server m configures, with the static headers of its
// secrets s, by name.
func (m MCP) Config(s MCPSecrets) session.MCPServer {
	srv := m.Server
	config := session.MCPServer{Name: srv.Name, Type: srv.Type, URL: srv.URL, Credential: srv.Credential}
	for _, name := range slices.Sorted(maps.Keys(s.Headers)) {
		config.Headers = append(config.Headers, session.MCPHeader{Name: name, Value: s.Headers[name]})
	}
	return config
}

// MCPServer is session.MCPServer without its static headers, which are
// secrets (Secrets.MCP).
type MCPServer struct {
	Name       string `json:"name"`
	Type       string `json:"type,omitempty"`
	URL        string `json:"url,omitempty"`
	Credential string `json:"credential,omitempty"`
}

// Knowledge is the agent host's brain: its store and graph kinds, its embedder,
// the default scope (Namespace and Principals), its kind and relation
// catalogs, and the kinds its agents may save.
type Knowledge struct {
	Store      Backend               `json:"store"`
	Graph      *Backend              `json:"graph,omitempty"`
	Embedder   *Embedder             `json:"embedder,omitempty"`
	Namespace  knowledge.Namespace   `json:"namespace"`
	Principals []string              `json:"principals,omitempty"`
	Kinds      knowledge.KindCatalog `json:"kinds,omitempty"`
	Relations  []Relation            `json:"relations,omitempty"`
	WriteKinds []string              `json:"write_kinds,omitempty"`
}

// Backend is a store or graph by its kind.
type Backend struct {
	Kind string `json:"kind"`
}

// Embedder is the embedding model and its vector size.
type Embedder struct {
	Model      string `json:"model"`
	Dimensions int    `json:"dimensions"`
}

// Relation is a relation the link tool may create, between records of the
// kinds From and To name (empty: any).
type Relation struct {
	Relation    string   `json:"relation"`
	Description string   `json:"description,omitempty"`
	From        []string `json:"from,omitempty"`
	To          []string `json:"to,omitempty"`
}

// Agent is an agent a session runs. Tools are qualified tool names, MCP
// server names and Specialists specialist names, each of the manifest's.
// BuiltinsDisabled names the built-in tools and groups the SDK left out.
type Agent struct {
	Name             string    `json:"name"`
	Default          bool      `json:"default,omitempty"`
	Model            string    `json:"model"`
	Prompt           []Section `json:"prompt"`
	Tools            []string  `json:"tools"`
	MCP              []string  `json:"mcp,omitempty"`
	Specialists      []string  `json:"specialists,omitempty"`
	PlanLock         bool      `json:"plan_lock,omitempty"`
	BuiltinsDisabled []string  `json:"builtins_disabled,omitempty"`
}

// Specialist is an agent an agent or specialist starts as a child session.
type Specialist struct {
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	Model       string    `json:"model"`
	Prompt      []Section `json:"prompt"`
	Tools       []string  `json:"tools"`
	Specialists []string  `json:"specialists,omitempty"`
}

// Section is one section of a system prompt.
type Section struct {
	Name string `json:"name"`
	Text string `json:"text"`
}

// HostHooks are the host hooks the agent host implements.
type HostHooks struct {
	Credentials bool `json:"credentials,omitempty"`
	Authorize   bool `json:"authorize,omitempty"`
	Scope       bool `json:"scope,omitempty"`
}

// Secrets is everything sensitive the engine needs to run an agent host's
// agents. A value of it never goes into a log, a span, a metric or an
// error text: errors name a secret by its path.
type Secrets struct {
	Providers map[string]Provider   `json:"providers,omitempty"`
	Brain     *BrainSecrets         `json:"brain,omitempty"`
	Sandbox   *SandboxSecrets       `json:"sandbox,omitempty"`
	MCP       map[string]MCPSecrets `json:"mcp,omitempty"`
}

// Provider is a model provider profile.
type Provider struct {
	Kind     string `json:"kind"`
	Endpoint string `json:"endpoint,omitempty"`
	APIKey   string `json:"api_key,omitempty"`
}

// BrainSecrets is where the brain's store, graph and embedder are.
type BrainSecrets struct {
	Store    DSN              `json:"store"`
	Graph    *DSN             `json:"graph,omitempty"`
	Embedder *EmbedderSecrets `json:"embedder,omitempty"`
}

// DSN is a backend's connection string.
type DSN struct {
	DSN string `json:"dsn"`
}

// EmbedderSecrets is an OpenAI-compatible embeddings endpoint and its key.
type EmbedderSecrets struct {
	Endpoint string `json:"endpoint"`
	APIKey   string `json:"api_key,omitempty"`
}

// SandboxSecrets are the sandbox supervisors the engine dials.
type SandboxSecrets struct {
	Supervisors []Supervisor `json:"supervisors"`
}

// Supervisor is one sandbox supervisor: its address, the server name and
// CA that verify it, and the client certificate and key the engine dials
// it with, in PEM.
type Supervisor struct {
	Address    string `json:"address"`
	ServerName string `json:"server_name"`
	CA         string `json:"ca"`
	Cert       string `json:"cert"`
	Key        string `json:"key"`
}

// MCPSecrets are an MCP server's static headers.
type MCPSecrets struct {
	Headers map[string]string `json:"headers"`
}

// ProviderKinds are the model provider kinds the engine has clients for.
var ProviderKinds = []string{"anthropic", "openai"}

// The values a model's Settings take.
var (
	efforts            = []string{"low", "medium", "high", "xhigh", "max"}
	reasoningLevels    = []string{"low", "medium", "high"}
	reasoningSummaries = []string{"auto", "concise", "detailed"}
)

// RunCommand is the name of the sandbox's built-in tool.
const RunCommand = "run_command"

// Validate checks the manifest and its secrets against each other and
// returns every failure, joined: the SDK before it builds an agent host, and the
// engine on every register. A failure names a secret by its path, never
// its value.
func Validate(m Manifest, s Secrets) error {
	var errs []error
	fail := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if m.AgentHost.Name == "" {
		fail("agent_host.name is required")
	}

	models := map[string]bool{}
	for i, model := range m.Models {
		if model.Name == "" || models[model.Name] {
			fail("models[%d]: name %q is empty or another model's", i, model.Name)
		}
		models[model.Name] = true
		if model.Model == "" {
			fail("models[%d]: model is required", i)
		}
		p, ok := s.Providers[model.Provider]
		st := model.Settings
		switch {
		case !ok:
			fail("models[%d]: provider %q has no secrets.providers.%s", i, model.Provider, model.Provider)
		case !slices.Contains(ProviderKinds, p.Kind):
			fail("secrets.providers.%s.kind %q is none of %v", model.Provider, p.Kind, ProviderKinds)
		case p.Kind == "anthropic" && (st.ReasoningLevel != "" || st.ReasoningSummary != "" || len(st.ProviderOnly) > 0):
			fail("models[%d]: reasoning_level, reasoning_summary and provider_only are openai settings", i)
		case p.Kind == "openai" && (st.MaxTokens != 0 || st.Effort != ""):
			fail("models[%d]: max_tokens and effort are anthropic settings", i)
		}
		if st.MaxTokens < 0 {
			fail("models[%d]: max_tokens %d is negative", i, st.MaxTokens)
		}
		for _, set := range []struct {
			name, value string
			values      []string
		}{{"effort", st.Effort, efforts}, {"reasoning_level", st.ReasoningLevel, reasoningLevels}, {"reasoning_summary", st.ReasoningSummary, reasoningSummaries}} {
			if set.value != "" && !slices.Contains(set.values, set.value) {
				fail("models[%d]: %s %q is none of %v", i, set.name, set.value, set.values)
			}
		}
	}
	for name := range s.Providers {
		if !slices.ContainsFunc(m.Models, func(model Model) bool { return model.Provider == name }) {
			fail("secrets.providers.%s is no model's provider", name)
		}
	}

	servers := map[string]bool{}
	for i, server := range m.MCP {
		if err := server.Config(s.MCP[server.Server.Name]).Validate(); err != nil {
			fail("mcp[%d]: %w", i, err)
		}
		if servers[server.Server.Name] {
			fail("mcp[%d]: server name %q is another server's", i, server.Server.Name)
		}
		servers[server.Server.Name] = true
	}
	for name := range s.MCP {
		if !servers[name] {
			fail("secrets.mcp.%s is no MCP server's", name)
		}
	}

	tools, sandboxed := map[string]bool{}, map[string]bool{}
	for i, tool := range m.Tools {
		name := tool.QualifiedName()
		if tool.Name == "" || tools[name] {
			fail("tools[%d]: name %q is empty or another tool's", i, name)
		}
		tools[name], sandboxed[name] = true, tool.Builtin == "sandbox"
		if tool.Schema["type"] != "object" {
			fail("tools[%d]: %s's schema is not a JSON Schema object", i, name)
		}
		if tool.Namespace != "" && servers[tool.Namespace] {
			fail("tools[%d]: namespace %q is an MCP server's name", i, tool.Namespace)
		}
	}

	switch k := m.Knowledge; {
	case k == nil && s.Brain != nil:
		fail("secrets.brain is set without knowledge")
	case k != nil && s.Brain == nil:
		fail("knowledge has no secrets.brain")
	case k != nil:
		if err := k.Namespace.Validate(); err != nil {
			fail("knowledge.namespace: %w", err)
		}
		for _, kind := range k.WriteKinds {
			if _, ok := k.Kinds[kind]; !ok {
				fail("knowledge.write_kinds: %q is none of knowledge.kinds", kind)
			}
		}
		if (k.Graph == nil) != (s.Brain.Graph == nil) {
			fail("knowledge.graph and secrets.brain.graph are not both set")
		}
		if (k.Embedder == nil) != (s.Brain.Embedder == nil) {
			fail("knowledge.embedder and secrets.brain.embedder are not both set")
		}
	}

	refs := func(path, model string, toolNames, specialists []string) {
		if !models[model] {
			fail("%s: model %q is none of models", path, model)
		}
		for _, name := range toolNames {
			if !tools[name] {
				fail("%s: tool %q is none of tools", path, name)
			}
		}
		for _, name := range specialists {
			if !slices.ContainsFunc(m.Specialists, func(sp Specialist) bool { return sp.Name == name }) {
				fail("%s: specialist %q is none of specialists", path, name)
			}
		}
	}
	commands := false
	if len(m.Agents) == 0 {
		fail("agents: at least one agent is required")
	}
	agents, defaults := map[string]bool{}, 0
	for i, a := range m.Agents {
		path := fmt.Sprintf("agents[%d]", i)
		if a.Name == "" || agents[a.Name] {
			fail("%s: name %q is empty or another agent's", path, a.Name)
		}
		agents[a.Name] = true
		if a.Default {
			defaults++
		}
		refs(path, a.Model, a.Tools, a.Specialists)
		for _, name := range a.MCP {
			if !servers[name] {
				fail("%s: MCP server %q is none of mcp", path, name)
			}
		}
		commands = commands || slices.ContainsFunc(a.Tools, func(name string) bool { return sandboxed[name] })
	}
	if defaults > 1 {
		fail("agents: %d agents are the default; at most one may be", defaults)
	}
	specialists := map[string]bool{}
	for i, sp := range m.Specialists {
		path := fmt.Sprintf("specialists[%d]", i)
		if sp.Name == "" || specialists[sp.Name] {
			fail("%s: name %q is empty or another specialist's", path, sp.Name)
		}
		specialists[sp.Name] = true
		refs(path, sp.Model, sp.Tools, sp.Specialists)
		commands = commands || slices.ContainsFunc(sp.Tools, func(name string) bool { return sandboxed[name] })
	}

	switch {
	case m.Sandbox != commands:
		fail("sandbox is %v, but the %s built-in is in an agent's or specialist's tools: %v", m.Sandbox, RunCommand, commands)
	case m.Sandbox && (s.Sandbox == nil || len(s.Sandbox.Supervisors) == 0):
		fail("sandbox has no secrets.sandbox.supervisors")
	case !m.Sandbox && s.Sandbox != nil:
		fail("secrets.sandbox is set without sandbox")
	}
	return errors.Join(errs...)
}
