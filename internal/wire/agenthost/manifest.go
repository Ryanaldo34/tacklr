package agenthost

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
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
	Attempts     int          `json:"attempts,omitempty"`
	BackoffMS    int          `json:"backoff_ms,omitempty"`
	MaxBackoffMS int          `json:"max_backoff_ms,omitempty"`
	TimeoutMS    int          `json:"timeout_ms,omitempty"`
	RetryOn      []fault.Kind `json:"retry_on,omitzero"`
	FailOn       []fault.Kind `json:"fail_on,omitzero"`
}

// Tool is one tool the agent host serves. Title is the call's title for
// clients, with {param} filled from the call's arguments. Sandbox is
// whether its runs may run scripts on the session's sandbox
// (sandbox.run).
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
	Sandbox     bool           `json:"sandbox,omitempty"`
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
		return a, Specialist{Name: a.Name, Model: a.Model, Prompt: a.Prompt, Tools: a.Tools, Specialists: a.Specialists, Mounts: a.Mounts}, nil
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
	Store      Backend                  `json:"store"`
	Graph      *Backend                 `json:"graph,omitempty"`
	Embedder   *Embedder                `json:"embedder,omitempty"`
	Namespace  knowledge.Namespace      `json:"namespace"`
	Principals []string                 `json:"principals,omitempty"`
	Kinds      knowledge.KindCatalog    `json:"kinds,omitempty"`
	Relations  []knowledge.RelationSpec `json:"relations,omitempty"`
	WriteKinds []string                 `json:"write_kinds,omitempty"`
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

// Agent is an agent a session runs. Tools are qualified tool names, MCP
// server names and Specialists specialist names, each of the manifest's.
// Mounts are the folders its sessions mount unless the session binds
// another of the same name.
type Agent struct {
	Name        string          `json:"name"`
	Default     bool            `json:"default,omitempty"`
	Model       string          `json:"model"`
	Prompt      []Section       `json:"prompt"`
	Tools       []string        `json:"tools"`
	MCP         []string        `json:"mcp,omitempty"`
	Specialists []string        `json:"specialists,omitempty"`
	Mounts      []mount.Binding `json:"mounts,omitempty"`
	PlanLock    bool            `json:"plan_lock,omitempty"`
}

// Specialist is an agent an agent or specialist starts as a child session.
type Specialist struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Model       string          `json:"model"`
	Prompt      []Section       `json:"prompt"`
	Tools       []string        `json:"tools"`
	Specialists []string        `json:"specialists,omitempty"`
	Mounts      []mount.Binding `json:"mounts,omitempty"`
}

// Section is one section of a system prompt.
type Section struct {
	Name string `json:"name"`
	Text string `json:"text"`
}

// HostHooks are the host hooks the agent host implements, and the names
// of the filesystems its file hook serves.
type HostHooks struct {
	Credentials bool     `json:"credentials,omitempty"`
	Authorize   bool     `json:"authorize,omitempty"`
	Scope       bool     `json:"scope,omitempty"`
	Filesystems []string `json:"filesystems,omitempty"`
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

// SandboxSecrets are the sandbox supervisors the engine dials, and the
// file gateway that serves their workers' files.
type SandboxSecrets struct {
	Supervisors []SandboxServer `json:"supervisors"`
	Gateway     SandboxServer   `json:"gateway"`
}

// SandboxServer is one sandbox supervisor or file gateway: its address, the
// server name and CA that verify it, and the client certificate and key
// the engine dials it with, in PEM.
type SandboxServer struct {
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

// The store and graph kinds the engine opens a brain on.
var (
	storeKinds = []string{"memory", "postgres"}
	graphKinds = []string{"helixgraph", "memory"}
)

// Validate checks the manifest and its secrets against each other and
// returns every failure, joined: the SDK before it registers, and the
// engine on every register. A failure names what to fix by the name an
// agent host gives it, with its index in the manifest, and never a
// secret's value.
func Validate(m Manifest, s Secrets) error {
	var errs []error
	fail := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if m.AgentHost.Name == "" {
		fail("the agent host has no name: give it one")
	}

	models := map[string]bool{}
	for i, model := range m.Models {
		at := fmt.Sprintf("model profile %q (models[%d])", model.Name, i)
		if model.Name == "" || models[model.Name] {
			fail("%s has no name or another profile's: give each profile a name of its own", at)
		}
		models[model.Name] = true
		if model.Model == "" {
			fail("%s has no model: set the provider's model id", at)
		}
		p, ok := s.Providers[model.Provider]
		st := model.Settings
		switch {
		case !ok:
			fail("%s has no provider secrets (secrets.providers.%s): give it its provider's kind and key", at, model.Provider)
		case !slices.Contains(ProviderKinds, p.Kind):
			fail("%s: provider kind %q is none of %v", at, p.Kind, ProviderKinds)
		case p.Kind == "anthropic" && (st.ReasoningLevel != "" || st.ReasoningSummary != "" || len(st.ProviderOnly) > 0):
			fail("%s is anthropic: reasoning level, reasoning summary and provider only are openai settings; use effort and max tokens", at)
		case p.Kind == "openai" && (st.MaxTokens != 0 || st.Effort != ""):
			fail("%s is openai: max tokens and effort are anthropic settings; use reasoning level and reasoning summary", at)
		}
		if st.MaxTokens < 0 {
			fail("%s: max tokens %d is negative", at, st.MaxTokens)
		}
		for _, set := range []struct {
			name, value string
			values      []string
		}{{"effort", st.Effort, efforts}, {"reasoning level", st.ReasoningLevel, reasoningLevels}, {"reasoning summary", st.ReasoningSummary, reasoningSummaries}} {
			if set.value != "" && !slices.Contains(set.values, set.value) {
				fail("%s: %s %q is none of %v", at, set.name, set.value, set.values)
			}
		}
	}
	for name := range s.Providers {
		if !slices.ContainsFunc(m.Models, func(model Model) bool { return model.Provider == name }) {
			fail("secrets.providers.%s is no model profile's provider", name)
		}
	}

	servers := map[string]bool{}
	for i, server := range m.MCP {
		if err := server.Config(s.MCP[server.Server.Name]).Validate(); err != nil {
			fail("mcp[%d]: %w", i, err)
		}
		if servers[server.Server.Name] {
			fail("MCP server %q (mcp[%d]) has another server's name: give each server a name of its own", server.Server.Name, i)
		}
		servers[server.Server.Name] = true
	}
	for name := range s.MCP {
		if !servers[name] {
			fail("secrets.mcp.%s is no MCP server's", name)
		}
	}

	tools := map[string]bool{}
	for i, tool := range m.Tools {
		name := tool.QualifiedName()
		at := fmt.Sprintf("tool %q (tools[%d])", name, i)
		if tool.Name == "" || tools[name] {
			fail("%s has no name or another tool's: rename it, or turn off the built-in of that name", at)
		}
		tools[name] = true
		if tool.Schema["type"] != "object" {
			fail("%s: its schema is not a JSON Schema object", at)
		}
		if tool.Namespace != "" && servers[tool.Namespace] {
			fail("%s: its namespace is an MCP server's name: rename the namespace or the server", at)
		}
	}

	switch k := m.Knowledge; {
	case k == nil && s.Brain != nil:
		fail("secrets.brain is set without knowledge")
	case k != nil && s.Brain == nil:
		fail("knowledge has no secrets.brain")
	case k != nil:
		if err := k.Namespace.Validate(); err != nil {
			fail("knowledge namespace: %w", err)
		}
		for _, kind := range k.WriteKinds {
			if _, ok := k.Kinds[kind]; !ok {
				fail("knowledge write kind %q is none of the knowledge kinds: add it to the kinds", kind)
			}
		}
		if !slices.Contains(storeKinds, k.Store.Kind) {
			fail("knowledge store kind %q is none of %v", k.Store.Kind, storeKinds)
		}
		if k.Graph != nil && !slices.Contains(graphKinds, k.Graph.Kind) {
			fail("knowledge graph kind %q is none of %v", k.Graph.Kind, graphKinds)
		}
		if (k.Graph == nil) != (s.Brain.Graph == nil) {
			fail("knowledge.graph and secrets.brain.graph are not both set")
		}
		if (k.Embedder == nil) != (s.Brain.Embedder == nil) {
			fail("knowledge.embedder and secrets.brain.embedder are not both set")
		}
	}

	refs := func(at, model string, toolNames, specialists []string, mounts []mount.Binding) {
		aliases := map[string]bool{}
		for j, b := range mounts {
			alias := b.Alias()
			if alias == "" || aliases[alias] {
				fail("%s: mount %d has no name or another mount's: give each mount a name of its own", at, j)
			}
			aliases[alias] = true
			if fs := b.Params[mount.ParamFilesystem]; b.Provider == mount.ProviderHost && !slices.Contains(m.HostHooks.Filesystems, fs) {
				fail("%s: mount %q is of filesystem %q, which is none of the agent host's filesystems", at, alias, fs)
			}
		}
		if !models[model] {
			fail("%s: model profile %q is none of the agent host's: name one of its model profiles", at, model)
		}
		for _, name := range toolNames {
			if !tools[name] {
				fail("%s: tool %q is none of the agent host's tools", at, name)
			}
		}
		for _, name := range specialists {
			if !slices.ContainsFunc(m.Specialists, func(sp Specialist) bool { return sp.Name == name }) {
				fail("%s: specialist %q is none of the agent host's specialists", at, name)
			}
		}
	}
	if len(m.Agents) == 0 {
		fail("the agent host has no agents: give it at least one")
	}
	agents, defaults := map[string]bool{}, 0
	for i, a := range m.Agents {
		at := fmt.Sprintf("agent %q (agents[%d])", a.Name, i)
		if a.Name == "" || agents[a.Name] {
			fail("%s has no name or another agent's: give each agent a name of its own", at)
		}
		agents[a.Name] = true
		if a.Default {
			defaults++
		}
		refs(at, a.Model, a.Tools, a.Specialists, a.Mounts)
		for _, name := range a.MCP {
			if !servers[name] {
				fail("%s: MCP server %q is none of the agent host's MCP servers", at, name)
			}
		}
	}
	if defaults > 1 {
		fail("%d agents are the default: mark at most one", defaults)
	}
	specialists := map[string]bool{}
	for i, sp := range m.Specialists {
		at := fmt.Sprintf("specialist %q (specialists[%d])", sp.Name, i)
		if sp.Name == "" || specialists[sp.Name] {
			fail("%s has no name or another specialist's: give each specialist a name of its own", at)
		}
		specialists[sp.Name] = true
		refs(at, sp.Model, sp.Tools, sp.Specialists, sp.Mounts)
	}

	switch sandboxed := slices.ContainsFunc(m.Tools, func(t Tool) bool { return t.Sandbox }); {
	case m.Sandbox != sandboxed:
		fail("sandbox is %v, but a tool uses the sandbox: %v", m.Sandbox, sandboxed)
	case m.Sandbox && (s.Sandbox == nil || len(s.Sandbox.Supervisors) == 0):
		for i, tool := range m.Tools {
			if tool.Sandbox {
				fail("tool %q (tools[%d]) uses the sandbox, but the agent host has none: give it a sandbox supervisor", tool.QualifiedName(), i)
			}
		}
	case !m.Sandbox && s.Sandbox != nil:
		fail("secrets.sandbox is set without sandbox")
	}
	if s.Sandbox != nil {
		endpoint := func(at string, e SandboxServer) {
			if e.Address == "" {
				fail("%s has no address: set its host:port", at)
			}
			if _, err := tls.X509KeyPair([]byte(e.Cert), []byte(e.Key)); err != nil {
				fail("%s: its cert and key are no PEM certificate and key the engine can dial it with: %w", at, err)
			}
			if !x509.NewCertPool().AppendCertsFromPEM([]byte(e.CA)) {
				fail("%s: its CA holds no PEM certificate to verify it with", at)
			}
		}
		for i, sup := range s.Sandbox.Supervisors {
			endpoint(fmt.Sprintf("sandbox supervisor %d", i), sup)
		}
		endpoint("sandbox gateway", s.Sandbox.Gateway)
	}
	return errors.Join(errs...)
}
