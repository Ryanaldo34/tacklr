package tacklr

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/skills"
)

// AgentOptions is the one agent: NewAgent checks and builds it.
type AgentOptions struct {
	// MaxWindowSize is the context window in tokens. Zero uses the model's
	// reported window.
	MaxWindowSize uint
	SystemPrompt  string
	Model         model.Model
	// ModelRetry is how a model request, and a count of its tokens, runs
	// again when it fails (see Retry). Zero Attempts is 3.
	ModelRetry Retry
	// Name is the label used in logs. It does not select behavior.
	Name string
	// Tools are host tools, such as web's and sandbox's. Give each tool its clients by closing over them in the
	// constructor (see NewTool). The plan, brain and specialist tools inject
	// from the fields below.
	Tools []*Tool
	// MCP connects the harness to MCPConfigs, and to the session's own MCP
	// servers (package mcp). It is required when there are MCP servers.
	MCP        session.MCPClient
	MCPConfigs []session.MCPServer
	// Specialists are the agents a session may start with
	// spawn_specialist, by name.
	Specialists []*Specialist
	// MCPRetry is how a call of each of MCPConfigs' servers' tools, one
	// side effect (SideEffect), runs again when it fails, by the server's
	// name. A server with none runs each call once: its tools' side
	// effects are unknown. A name that is none of MCPConfigs' fails
	// NewAgent.
	MCPRetry map[string]Retry
	// Skills is where the agent's skills come from (skills.Dir for a local
	// directory, or the host's own Provider). The system prompt lists each
	// skill's name and description; read_skill reads one through it. Nil:
	// no skills.
	Skills skills.Provider
	// Brain enables the knowledge tools (search, open, related, save, and
	// link when the engine has a graph) when non-nil. Specialists use the
	// same engine. The host builds the store, and the graph with
	// brain.WithGraph, each with its own embedding, and passes the engine
	// to NewAgent. The harness does not construct backends.
	Brain *brain.Engine
	// BrainWriteKinds are the kinds the save tool may write; it lists them
	// as its kind choices, each with its registered description and fields.
	// Empty: no save tool. Register them with brain.WithKinds.
	// Ignored when Brain is nil.
	BrainWriteKinds []string
	// SearchNamespace is the host ceiling for brain tools: the widest
	// namespace a session may read or write. Each tool call may add attrs
	// to narrow it; it cannot change ceiling values. Required when Brain is
	// set, unless SessionScope gives each session its own. Specialists get
	// a copy.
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
}

// Turn is the session a harness runs the agent for.
type Turn struct {
	// ID is the session's id, and Root the id of the root of its tree:
	// the session whose credentials it uses (empty: ID); Parent is the
	// session that started it, if any.
	ID, Root, Parent string
	// Specialist is the specialist the session runs, by name; empty runs
	// the agent itself.
	Specialist string
	// MCP are the session's own MCP servers, besides the agent's.
	MCP []session.MCPServer
	// Credentials is the host's source of its users' credentials: side
	// effects read them (Attempt.Credential), and an MCP server with a
	// Credential connects with its own. Nil has none.
	Credentials credential.Credentials
	// AgentHost is the registration whose agent host serves tools, specialists and
	// MCP servers besides the agent's own: a session runs the tools of the
	// agent host's default agent, or of the agent host's specialist it runs, which
	// it may spawn the specialists of, and every session of the tree the
	// MCP servers of the default agent. A specialist of the agent's own
	// runs none of the agent host's tools. Nil: no agent host.
	AgentHost *registry.Registration
}

// Agent is AgentOptions checked and built once, for every session a
// process runs: the options, the skills' catalog, and every specialist of
// its tree with the options its sessions run with. Harness builds one
// session's harness from it.
type Agent struct {
	opts   AgentOptions
	skills []skills.Summary
	// specialists are the options of every specialist of the agent's tree,
	// by its name, which is unique in the tree.
	specialists map[string]AgentOptions
}

// NewAgent checks opts and builds the agent: MaxWindowSize from the model
// when it is zero, the skills' catalog, and each specialist of the tree.
// It fails naming the option that is wrong, for a specialist that is not
// valid or whose name another specialist of the tree has, and with the
// skills provider's error. A server that names a Credential needs the
// host's Credentials, which Check and Harness are given.
func NewAgent(ctx context.Context, opts AgentOptions) (*Agent, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	a := &Agent{specialists: map[string]AgentOptions{}}
	if opts.Skills != nil {
		listed, err := opts.Skills.List(ctx)
		if err != nil {
			return nil, fmt.Errorf("initialize skills: %w", err)
		}
		a.skills = listed
	}
	var err error
	if a.opts, err = sized(opts); err != nil {
		return nil, err
	}
	if err := a.add(opts, opts.Specialists); err != nil {
		return nil, err
	}
	if _, err := a.options("", nil); err != nil {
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

// sized is opts with MaxWindowSize from its model when it is zero. It
// fails with the model's error.
func sized(opts AgentOptions) (AgentOptions, error) {
	if opts.MaxWindowSize > 0 {
		return opts, nil
	}
	size, err := opts.Model.MaxContextWindow()
	if err != nil {
		return opts, fmt.Errorf("tacklr: resolve model context window: %w", err)
	}
	opts.MaxWindowSize = uint(size)
	return opts, nil
}

// add checks specs and the specialists nested in them and adds each to the
// agent's, with the options its sessions run with on base, the agent's
// options as the host gave them: a specialist's own are its model, its
// instructions and its tools, which Validate checks.
func (a *Agent) add(base AgentOptions, specs []*Specialist) error {
	for _, spec := range specs {
		if spec.Name == "" {
			return errors.New("tacklr: Specialist.Name is required")
		}
		if _, ok := a.specialists[spec.Name]; ok {
			return fmt.Errorf("tacklr: duplicate Specialist name %s", spec.Name)
		}
		so := base
		so.SystemPrompt, so.Model, so.Tools, so.Specialists = spec.Instructions, spec.Model, slices.Clone(spec.Tools), spec.Specialists
		if err := so.Validate(); err != nil {
			return fmt.Errorf("specialist %s: %w", spec.Name, err)
		}
		so, err := sized(so)
		if err != nil {
			return fmt.Errorf("specialist %s: %w", spec.Name, err)
		}
		a.specialists[spec.Name] = so
		if err := a.add(base, spec.Specialists); err != nil {
			return fmt.Errorf("specialist %s: %w", spec.Name, err)
		}
	}
	return nil
}

// Label names a session of specialist in telemetry: the specialist's name,
// else the agent's.
func (a *Agent) Label(specialist string) string {
	return cmp.Or(specialist, a.opts.Name)
}

// options are the options of a session of specialist with its own MCP
// servers: the specialist's, else the agent's when it is empty. It fails
// with ErrInvalid for a specialist that is not one of the agent's, and
// for MCP servers that are not valid, share a name, or have no client to
// connect them.
func (a *Agent) options(specialist string, servers []session.MCPServer) (AgentOptions, error) {
	opts, ok := a.opts, true
	if specialist != "" {
		opts, ok = a.specialists[specialist]
	}
	if !ok {
		return opts, fmt.Errorf("%w: specialist %q is not one of the agent's", ErrInvalid, specialist)
	}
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
// with the host's creds: the specialist it runs, which must be one of the
// agent's (empty runs the agent), and its own MCP servers, each valid and
// named apart from each other and from the agent's; a server that names a
// Credential needs creds. It fails with ErrInvalid.
func (a *Agent) Check(specialist string, servers []session.MCPServer, creds credential.Credentials) error {
	opts, err := a.options(specialist, servers)
	if i := slices.IndexFunc(opts.MCPConfigs, func(c session.MCPServer) bool { return c.Credential != "" }); err == nil && i >= 0 && creds == nil {
		return fmt.Errorf("%w: MCP server %q names a Credential, but the host gave no Credentials to read it from", ErrInvalid, opts.MCPConfigs[i].Name)
	}
	return err
}

// Harness builds the harness of turn's session: a specialist session runs
// its specialist, the agent's own or else its agent host's, which runs on the
// agent's options with its own prompt, tools and specialists. It connects
// the agent's MCP servers, its agent host's and the session's, a server with
// a Credential with the token the turn's Credentials give for the root
// session. It fails with the error of a server it cannot connect or whose
// credential it cannot read, which a retry of the step may clear, so
// every build of a session has the same tools; with SessionScope's error;
// and with ErrInvalid for a turn Check refuses.
func (a *Agent) Harness(ctx context.Context, turn Turn) (*Harness, error) {
	specialist, servers := turn.Specialist, turn.MCP
	var spec agenthost.Specialist
	var hosted bool
	var info agenthost.Session
	var retries map[string]Retry
	if reg := turn.AgentHost; reg != nil {
		info = agenthost.Session{ID: turn.ID, Root: cmp.Or(turn.Root, turn.ID), Parent: turn.Parent, Agent: reg.Manifest.DefaultAgent().Name, Specialist: turn.Specialist}
		_, own := a.specialists[specialist]
		spec, hosted = reg.Manifest.Session(specialist)
		hosted = hosted && !own
		if hosted {
			specialist = ""
		}
		var more []session.MCPServer
		more, retries = hostedServers(reg)
		servers = slices.Concat(more, servers)
	}
	if err := a.Check(specialist, servers, turn.Credentials); err != nil {
		return nil, err
	}
	opts, _ := a.options(specialist, servers)
	if hosted && turn.Specialist != "" {
		opts.SystemPrompt, opts.Tools, opts.Specialists = agenthost.Join(spec.Prompt), nil, nil
	}
	opts.MCPRetry = joined(opts.MCPRetry, retries)
	scope, err := opts.sessionScope(ctx, turn.ID)
	if err != nil {
		return nil, err
	}
	opts.SearchNamespace, opts.SearchPrincipals = scope.Namespace, scope.Principals
	names := make([]string, 0, len(opts.Specialists)+len(spec.Specialists))
	for _, s := range opts.Specialists {
		names = append(names, s.Name)
	}
	label, tools := a.Label(turn.Specialist), a.tools(opts, scope, turn.ID)
	if hosted {
		names = append(names, spec.Specialists...)
		tools = append(tools, hostedTools(turn.AgentHost, spec, info)...)
	}
	runner := NewToolRunner(turn, label, tools, names...)
	mcpTools, mcpClose, err := connectMCP(ctx, opts, runner.turn)
	if err != nil {
		return nil, err
	}
	runner.tools = append(runner.tools, mcpTools...)
	h := newHarness(runner, opts, brain.Scope{Namespace: scope.Namespace.Clone(), Principals: slices.Clone(scope.Principals)}, a.skills)
	h.mcpClose = mcpClose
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

// tools are the tools of a harness of opts for session id with scope: the
// host's, read_skill when the agent has skills, the plan tools, the brain
// tools when it has a brain, spawn_specialist when it has specialists,
// and list_children and cancel_child, for its jobs and specialists.
func (a *Agent) tools(opts AgentOptions, scope brain.Scope, id string) []*Tool {
	tools := slices.Clone(opts.Tools)
	if len(a.skills) > 0 {
		tools = append(tools, skillTool(opts.Skills))
	}
	tools = append(tools, newCreatePlanTool(), newEditPlanTool(), newCompleteTodoTool(), newListPlanTool(), askUserTool())
	if opts.Brain != nil {
		tools = append(tools, newBrainTools(opts.Brain, scope, id, opts.BrainWriteKinds)...)
	}
	if len(opts.Specialists) > 0 {
		tools = append(tools, spawnTool())
	}
	return append(tools, listChildrenTool(), cancelChildTool())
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

// skillTool is read_skill, which reads a skill of the catalog from p.
func skillTool(p skills.Provider) *Tool {
	return NewTool(ToolConfig{
		Name:        "read_skill",
		Description: "Load the full instructions for a skill listed in the skills catalog. Call when that method should shape the current work. Returns the skill body. Fails if the name is not in the catalog.",
		Handler: func(ctx context.Context, args struct {
			Name string `json:"name" desc:"Skill name from the available skills catalog"`
		}) (string, error) {
			skill, err := p.Read(ctx, args.Name)
			if err != nil {
				return "", err
			}
			return skill.Instructions, nil
		},
	})
}
