package tacklr

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/sandbox"
	"github.com/ryanaldo34/tacklr/session"
)

// AgentOptions is the one agent: NewAgent checks and builds it.
type AgentOptions struct {
	// MaxWindowSize is the context window in tokens. Zero uses the model's
	// reported window.
	MaxWindowSize uint
	// SystemPrompt is the system prompt of a session that runs no agent
	// host's agent; an agent host's agent's is the agent host's.
	SystemPrompt string
	Model        model.Model
	// ModelRetry is how a model request, and a count of its tokens, runs
	// again when it fails (see Retry). Zero Attempts is 3.
	ModelRetry Retry
	// Name is the label used in logs. It does not select behavior.
	Name string
	// Tools are tools the engine runs in process. Give each tool its
	// clients by closing over them in the constructor (see NewTool).
	Tools []*Tool
	// MCP connects the harness to MCPConfigs, and to the session's own MCP
	// servers (package mcp). It is required when there are MCP servers.
	MCP        session.MCPClient
	MCPConfigs []session.MCPServer
	// MCPRetry is how a call of each of MCPConfigs' servers' tools, one
	// side effect (SideEffect), runs again when it fails, by the server's
	// name. A server with none runs each call once: its tools' side
	// effects are unknown. A name that is none of MCPConfigs' fails
	// NewAgent.
	MCPRetry map[string]Retry
	// Brain is the brain the knowledge hooks of an agent host that
	// configures knowledge reach, and that keeps the messages leaving a
	// session's window for search. The host builds the store, and the
	// graph with brain.WithGraph, each with its own embedding, and passes
	// the engine to NewAgent. The harness does not construct backends.
	Brain *brain.Engine
	// SearchNamespace is the host ceiling of the knowledge hooks: the
	// widest namespace a session may read or write. Each hook may add
	// attrs to narrow it; it cannot change ceiling values. Required when
	// Brain is set, unless SessionScope gives each session its own.
	SearchNamespace brain.Namespace
	// SearchPrincipals are the caller's identities (user and group ids) checked
	// against object Readers, so search only returns source files the caller can
	// open at the source.
	SearchPrincipals []string
	// SessionScope, when set, gives each session its own brain scope. The
	// runtime calls it with the session's id when it builds the session's
	// harness and when it deletes the session's messages. The scope's
	// Namespace and Principals replace SearchNamespace and SearchPrincipals
	// for that session. Use it when one agent serves many tenants or users.
	// A specialist's session id is {parent}/j/{name}/{unique}, so the
	// host can give a specialist its parent's scope. An error fails the step
	// that asked.
	SessionScope func(ctx context.Context, sessionID string) (brain.Scope, error)
	// Sandbox is the sandbox the sandbox hook of an agent host that turns
	// on run_command runs scripts on: each session's on a worker of its
	// own, which its first script starts and its harness closes.
	Sandbox *sandbox.Client
}

// Turn is the session a harness runs the agent for.
type Turn struct {
	// ID is the session's id, and Root the id of the root of its tree:
	// the session whose credentials it uses (empty: ID); Parent is the
	// session that started it, if any.
	ID, Root, Parent string
	// Specialist is the agent host's specialist the session runs, by
	// name; empty runs the agent.
	Specialist string
	// MCP are the session's own MCP servers, besides the agent's.
	MCP []session.MCPServer
	// Credentials is the host's source of its users' credentials: side
	// effects read them (Attempt.Credential), and an MCP server with a
	// Credential connects with its own. Nil has none.
	Credentials credential.Credentials
	// AgentHost is the registration whose agent host serves the session's
	// agent: a session runs the agent host's default agent, or its
	// specialist the session runs, with the agent or specialist's system
	// prompt, its tools, built-ins included, which run in the agent host,
	// and the specialists it may spawn, and every session of the tree the
	// MCP servers of the default agent. Nil: no agent host; the session
	// runs the options' own prompt and tools.
	AgentHost *registry.Registration
}

// Agent is AgentOptions checked and built once, for every session a
// process runs. Harness builds one session's harness from it.
type Agent struct {
	opts AgentOptions
}

// NewAgent checks opts and builds the agent: MaxWindowSize from the model
// when it is zero. It fails naming the option that is wrong. A server that
// names a Credential needs the host's Credentials, which Check and Harness
// are given.
func NewAgent(_ context.Context, opts AgentOptions) (*Agent, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if opts.MaxWindowSize == 0 {
		size, err := opts.Model.MaxContextWindow()
		if err != nil {
			return nil, fmt.Errorf("tacklr: resolve model context window: %w", err)
		}
		opts.MaxWindowSize = uint(size)
	}
	a := &Agent{opts: opts}
	if _, err := a.options(nil); err != nil {
		return nil, err
	}
	return a, nil
}

// modelRetry is ModelRetry with its default Attempts.
func (opts AgentOptions) modelRetry() Retry {
	r := opts.ModelRetry
	r.Attempts = cmp.Or(r.Attempts, 3)
	return r
}

// Label names a session of specialist in telemetry: the specialist's name,
// else the agent's.
func (a *Agent) Label(specialist string) string {
	return cmp.Or(specialist, a.opts.Name)
}

// options are the agent's options with a session's own MCP servers. It
// fails with ErrInvalid for MCP servers that are not valid, share a name,
// or have no client to connect them.
func (a *Agent) options(servers []session.MCPServer) (AgentOptions, error) {
	opts := a.opts
	opts.MCPConfigs = slices.Concat(opts.MCPConfigs, servers)
	if len(opts.MCPConfigs) > 0 && opts.MCP == nil {
		return opts, fmt.Errorf("%w: AgentOptions.MCP is required with MCP servers", ErrInvalid)
	}
	seen := make(map[string]struct{}, len(opts.MCPConfigs))
	for _, config := range opts.MCPConfigs {
		if err := config.Validate(); err != nil {
			return opts, fmt.Errorf("%w: %w", ErrInvalid, err)
		}
		if _, ok := seen[config.Name]; ok {
			return opts, fmt.Errorf("%w: duplicate MCP server name %q", ErrInvalid, config.Name)
		}
		seen[config.Name] = struct{}{}
	}
	return opts, nil
}

// Check checks a session's request before it reaches the session, run
// with the host's creds: the specialist it runs, which must be empty (an
// agent host's specialists are started by their parents), and its own MCP
// servers, each valid and named apart from each other and from the
// agent's; a server that names a Credential needs creds. It fails with
// ErrInvalid.
func (a *Agent) Check(specialist string, servers []session.MCPServer, creds credential.Credentials) error {
	if specialist != "" {
		return fmt.Errorf("%w: specialist %q is not one of the agent's", ErrInvalid, specialist)
	}
	opts, err := a.options(servers)
	if i := slices.IndexFunc(opts.MCPConfigs, func(c session.MCPServer) bool { return c.Credential != "" }); err == nil && i >= 0 && creds == nil {
		return fmt.Errorf("%w: MCP server %q names a Credential, but the host gave no Credentials to read it from", ErrInvalid, opts.MCPConfigs[i].Name)
	}
	return err
}

// Harness builds the harness of turn's session. A session of an agent
// host runs its agent or specialist (Turn.AgentHost) on the agent's
// options, with the agent host's MCP servers besides; any other runs the
// options' own prompt and tools. It connects the agent's MCP servers, its
// agent host's and the session's, a server with a Credential with the
// token the turn's Credentials give for the root session. It fails with
// the error of a server it cannot connect or whose credential it cannot
// read, which a retry of the step may clear, so every build of a session
// has the same tools; with SessionScope's error; and with ErrInvalid for a
// specialist the agent host does not have, for an agent host with
// knowledge or run_command whose options have no Brain or Sandbox, and for
// MCP servers Check refuses.
func (a *Agent) Harness(ctx context.Context, turn Turn) (*Harness, error) {
	turn.Root = cmp.Or(turn.Root, turn.ID)
	servers, specialist := turn.MCP, turn.Specialist
	var retries map[string]Retry
	if reg := turn.AgentHost; reg != nil {
		var more []session.MCPServer
		more, retries = hostedServers(reg)
		servers, specialist = slices.Concat(more, servers), ""
	}
	if err := a.Check(specialist, servers, turn.Credentials); err != nil {
		return nil, err
	}
	opts, _ := a.options(servers)
	opts.MCPRetry = joined(opts.MCPRetry, retries)
	scope, err := opts.sessionScope(ctx, turn.ID)
	if err != nil {
		return nil, err
	}
	prompt, tools, lock := opts.SystemPrompt, opts.Tools, false
	var specialists []string
	var host *hosted
	if reg := turn.AgentHost; reg != nil {
		spec, ok := reg.Manifest.Session(turn.Specialist)
		if !ok {
			return nil, fmt.Errorf("%w: specialist %q is not one of the agent host's", ErrInvalid, turn.Specialist)
		}
		switch {
		case reg.Manifest.Knowledge != nil && opts.Brain == nil:
			return nil, fmt.Errorf("%w: the agent host has knowledge, and AgentOptions.Brain is nil", ErrInvalid)
		case reg.Manifest.Sandbox && opts.Sandbox == nil:
			return nil, fmt.Errorf("%w: the agent host has run_command, and AgentOptions.Sandbox is nil", ErrInvalid)
		}
		host = &hosted{reg: reg, brain: opts.Brain, scope: scope,
			info: agenthost.Session{ID: turn.ID, Root: turn.Root, Parent: turn.Parent, Agent: reg.Manifest.DefaultAgent().Name, Specialist: turn.Specialist}}
		if reg.Manifest.Sandbox {
			host.sandbox = sandbox.NewWarm(opts.Sandbox, turn.ID, turn.Root)
		}
		prompt, specialists = agenthost.Join(spec.Prompt), spec.Specialists
		tools = host.tools(spec)
		if turn.Specialist == "" {
			tools, lock = slices.Concat(opts.Tools, tools), reg.Manifest.DefaultAgent().PlanLock
		}
	}
	runner := NewToolRunner(turn, a.Label(turn.Specialist), tools, specialists...)
	runner.planLock = lock
	mcpTools, mcpClose, err := connectMCP(ctx, opts, runner.turn)
	if err != nil {
		return nil, err
	}
	runner.tools = append(runner.tools, mcpTools...)
	h := newHarness(runner, opts, brain.Scope{Namespace: scope.Namespace.Clone(), Principals: slices.Clone(scope.Principals)}, prompt)
	h.mcpClose = mcpClose
	if host != nil {
		h.sandbox = host.sandbox
	}
	return h, nil
}

// joined is a copy of m with more's entries.
func joined[M ~map[string]V, V any](m, more M) M {
	out := make(M, len(m)+len(more))
	maps.Copy(out, m)
	maps.Copy(out, more)
	return out
}

// connectMCP connects opts' MCP servers for turn and is their tools, each
// call one side effect run again as the server's MCPRetry says, and the
// func that closes them. A server with a Credential connects with the
// token of its credential, which turn's Credentials give for the root
// session (Check refuses one without Credentials). It fails with the
// error of a credential it cannot read, an expiry naming it, or of the
// servers it cannot connect.
func connectMCP(ctx context.Context, opts AgentOptions, turn Turn) ([]*Tool, func(), error) {
	if len(opts.MCPConfigs) == 0 {
		return nil, nil, nil
	}
	servers := slices.Clone(opts.MCPConfigs)
	for i, srv := range servers {
		if srv.Credential == "" {
			continue
		}
		name := session.MCPCredential(srv.Name)
		c, err := turn.Credentials.Get(ctx, turn.Root, name)
		if err != nil {
			return nil, nil, credential.Named(name, err)
		}
		servers[i] = srv.WithToken(c.Token)
	}
	found, closeAll, err := opts.MCP.Connect(ctx, servers)
	if err != nil {
		return nil, nil, err
	}
	tools := make([]*Tool, len(found))
	for i, t := range found {
		retry := opts.MCPRetry[t.Server]
		tools[i] = &Tool{
			name:        t.Name,
			description: t.Description,
			namespace:   t.Server,
			parameters:  t.Schema,
			handler: func(_ context.Context, args json.RawMessage, cc *CallContext) (string, error) {
				return SideEffect(cc, "call", retry, func(ctx context.Context, _ Attempt) (string, error) {
					return t.Call(ctx, args)
				})
			},
		}
	}
	return tools, func() { _ = closeAll() }, nil
}

// sessionScope is the brain scope of session id: the one SessionScope
// gives it, else SearchNamespace and SearchPrincipals.
func (opts AgentOptions) sessionScope(ctx context.Context, id string) (brain.Scope, error) {
	if opts.SessionScope == nil {
		return brain.Scope{Namespace: opts.SearchNamespace, Principals: opts.SearchPrincipals}, nil
	}
	scope, err := opts.SessionScope(ctx, id)
	if err != nil {
		return brain.Scope{}, fmt.Errorf("session %s scope: %w", id, err)
	}
	return scope, nil
}

// Save makes the brain write k in the agent's brain. It fails with the
// brain's error.
func (a *Agent) Save(ctx context.Context, k Keep) error {
	return a.opts.Brain.SaveSessionMessages(ctx, k.Scope.Namespace, k.Session, k.ID, k.Messages)
}

// ForgetSession deletes the messages session id saved in the agent's
// brain, in the session's own namespace. An agent without a brain saved
// none.
func (a *Agent) ForgetSession(ctx context.Context, id string) error {
	if a.opts.Brain == nil {
		return nil
	}
	scope, err := a.opts.sessionScope(ctx, id)
	if err != nil {
		return err
	}
	return a.opts.Brain.Erase(ctx, brain.Scope{Namespace: scope.Namespace.ForSession(id)})
}

// Validate checks the construction contract: a model, a SearchNamespace
// with Brain, and MCPRetry only for MCPConfigs' servers. It changes nothing and makes no call. NewAgent
// checks the MCP servers themselves as Agent.Check does.
func (opts AgentOptions) Validate() error {
	if opts.Model == nil {
		return fmt.Errorf("tacklr: AgentOptions.Model is required")
	}
	if opts.Brain != nil {
		if err := opts.SearchNamespace.Validate(); err != nil {
			return fmt.Errorf("tacklr: AgentOptions.SearchNamespace is required with Brain: %w", err)
		}
	}
	for name := range opts.MCPRetry {
		if !slices.ContainsFunc(opts.MCPConfigs, func(c session.MCPServer) bool { return c.Name == name }) {
			return fmt.Errorf("tacklr: AgentOptions.MCPRetry: %q is none of MCPConfigs' servers", name)
		}
	}
	return nil
}
