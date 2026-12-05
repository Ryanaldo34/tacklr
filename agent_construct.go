package tacklr

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/skills"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// AgentOptions is the one agent: NewAgent checks and builds it.
type AgentOptions struct {
	// MaxWindowSize is the context window in tokens. Zero uses the model's
	// reported window.
	MaxWindowSize uint
	SystemPrompt  string
	Model         Model
	// Name is the label used in logs. It does not select behavior.
	Name string
	// Tools are host tools, including optional tools from web, shell and
	// workspace. Give each tool its clients by closing over them in the
	// constructor (see NewTool). The plan, brain and specialist tools inject
	// from the fields below.
	Tools []*Tool
	// MCP connects the harness to MCPConfigs, and to the session's own MCP
	// servers (package mcp). It is required when there are MCP servers.
	MCP        session.MCPClient
	MCPConfigs []session.MCPServer
	// Specialists are the jobs a session may start: model specialists and
	// Run funcs, by name.
	Specialists []*Specialist
	// ToolInterceptors wrap each tool call (outermost first). Built-in
	// planning lock and OnCall middleware are installed after these.
	// Hosts cannot omit the planning lock; specialist sessions skip it.
	ToolInterceptors []ToolInterceptor
	// AllowTools are tools (by the name the model calls them, namespace__name
	// for a namespaced tool) that run without a permission prompt. A user's
	// reject-always still wins. A name that is not one of the agent's tools,
	// nor of one of its MCPConfigs servers, fails NewAgent.
	AllowTools []string
	// Skills is where the agent's skills come from (skills.Dir for a local
	// directory, or the host's own Provider). The system prompt lists each
	// skill's name and description; read_skill reads one through it. Nil:
	// no skills.
	Skills skills.Provider
	// Brain enables the knowledge tools (search, open, related, save, and
	// link when the engine has a graph) when non-nil. Workers inherit the
	// same engine. The host builds the store, and the graph with
	// brain.WithGraph, each with its own embedding, and passes the engine
	// to NewAgent. The harness does not construct backends.
	Brain *brain.Engine
	// BrainWriteKinds are the kinds the save tool may write; it lists them
	// as its kind choices, each with its registered description and fields.
	// Empty: no save tool. Register them with brain.WithKinds or ApplyKinds.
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
	// A child session's id starts with its parent's id (ChildID), so the
	// host can give a child its parent's scope. An error fails the step
	// that asked.
	SessionScope func(ctx context.Context, sessionID string) (brain.Scope, error)
}

// Turn is the session a harness runs the agent for.
type Turn struct {
	// ID is the session's id.
	ID string
	// Specialist is the specialist the session runs, by name; empty runs
	// the agent itself.
	Specialist string
	// MCP are the session's own MCP servers, with their credentials,
	// besides the agent's.
	MCP []session.MCPServer
	// MaxJobs is how many jobs the session may run at once (zero: no
	// limit).
	MaxJobs int
}

// Agent is AgentOptions checked and built once, for every session a
// process runs: the options, the skills' catalog, and the options each
// model specialist's sessions run with. Harness builds one session's
// harness from it.
type Agent struct {
	opts   AgentOptions
	skills []skills.Summary
	// specialists are the options of each model specialist, by name.
	specialists map[string]AgentOptions
}

// NewAgent checks opts and builds the agent: MaxWindowSize from the model
// when it is zero, the skills' catalog, and each model specialist as an
// agent of its own, on the agent's world. It fails naming the option that
// is wrong, and with the skills provider's error.
func NewAgent(ctx context.Context, opts AgentOptions) (*Agent, error) {
	a := &Agent{specialists: map[string]AgentOptions{}}
	if opts.Skills != nil {
		listed, err := opts.Skills.List(ctx)
		if err != nil {
			return nil, fmt.Errorf("initialize skills: %w", err)
		}
		a.skills = listed
	}
	orig := opts
	if err := a.check(&opts, Turn{}); err != nil {
		return nil, err
	}
	a.opts = opts
	var add func(specs []*Specialist) error
	add = func(specs []*Specialist) error {
		for _, spec := range specs {
			if _, ok := a.specialists[spec.Name]; ok || spec.Model == nil {
				continue
			}
			so := orig
			so.SystemPrompt, so.Model, so.Tools, so.Specialists, so.AllowTools = spec.Instructions, spec.Model, slices.Clone(spec.Tools), spec.Specialists, nil
			if err := a.check(&so, Turn{Specialist: spec.Name}); err != nil {
				return fmt.Errorf("specialist %s: %w", spec.Name, err)
			}
			a.specialists[spec.Name] = so
			if err := add(spec.Specialists); err != nil {
				return err
			}
		}
		return nil
	}
	if err := add(opts.Specialists); err != nil {
		return nil, err
	}
	return a, nil
}

// check validates opts, the agent's or a specialist's, and checks that
// AllowTools names the tools a harness of opts has or the tools of its
// MCP servers.
func (a *Agent) check(opts *AgentOptions, turn Turn) error {
	if err := opts.Validate(); err != nil {
		return err
	}
	h, err := a.harness(*opts, turn, brain.Scope{})
	if err != nil {
		return err
	}
	for _, name := range opts.AllowTools {
		server, _ := message.SplitQualified(name)
		mcp := server != "" && slices.ContainsFunc(opts.MCPConfigs, func(c session.MCPServer) bool { return c.Name == server })
		if !mcp && !slices.ContainsFunc(h.tools, func(t *Tool) bool { return t.QualifiedName() == name }) {
			return fmt.Errorf("tacklr: AgentOptions.AllowTools: %q is not a registered tool", name)
		}
	}
	return nil
}

// Harness builds the harness of turn's session: a specialist session runs
// its specialist. It connects the agent's MCP servers and the session's;
// a server that does not answer is skipped. It fails with ErrNotFound for
// a specialist the agent has not, with an invalid or duplicate MCP server
// of the session, and with SessionScope's error.
func (a *Agent) Harness(ctx context.Context, turn Turn) (*Harness, error) {
	opts := a.opts
	if turn.Specialist != "" {
		spec, ok := a.specialists[turn.Specialist]
		if !ok {
			return nil, fmt.Errorf("%w: specialist %q", ErrNotFound, turn.Specialist)
		}
		opts = spec
	}
	if len(turn.MCP) > 0 {
		opts.MCPConfigs = slices.Concat(opts.MCPConfigs, turn.MCP)
		if err := validateMCP(opts); err != nil {
			return nil, err
		}
	}
	scope, err := opts.sessionScope(ctx, turn.ID)
	if err != nil {
		return nil, err
	}
	h, _ := a.harness(opts, turn, scope)
	h.initMCP(ctx)
	return h, nil
}

// NewHarness builds the harness of opts for turn's session: NewAgent and
// Agent.Harness, for a host that runs one session.
func NewHarness(ctx context.Context, opts AgentOptions, turn Turn) (*Harness, error) {
	a, err := NewAgent(ctx, opts)
	if err != nil {
		return nil, err
	}
	return a.Harness(ctx, turn)
}

// harness is the harness of opts, checked, for turn's session with scope,
// before its MCP servers connect: its tools, built-in ones too, and its
// specialists. It fails for an invalid or duplicate specialist.
func (a *Agent) harness(opts AgentOptions, turn Turn, scope brain.Scope) (*Harness, error) {
	opts.SearchNamespace, opts.SearchPrincipals = scope.Namespace, scope.Principals
	h := &Harness{
		opts:           opts,
		turn:           turn,
		scope:          brain.Scope{Namespace: scope.Namespace.Clone(), Principals: slices.Clone(scope.Principals)},
		tools:          slices.Clone(opts.Tools),
		specialists:    make(map[string]*Specialist),
		skillSummaries: a.skills,
		resources:      &resources{},
	}
	chain := slices.Clone(opts.ToolInterceptors)
	if turn.Specialist == "" {
		chain = append(chain, h.planningWriteLock)
	}
	h.toolRunner = newToolRunner(append(chain, h.onCall)...)
	if len(a.skills) > 0 {
		h.tools = append(h.tools, h.skillTool())
	}
	if err := h.initSpecialists(opts.Specialists); err != nil {
		return nil, err
	}
	h.injectBuiltinTools()
	return h, nil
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

// Validate checks the construction contract and fills MaxWindowSize from the
// model when the host left it at zero.
func (opts *AgentOptions) Validate() error {
	if opts.Model == nil {
		return fmt.Errorf("tacklr: AgentOptions.Model is required")
	}
	if opts.MaxWindowSize == 0 {
		size, err := opts.Model.MaxContextWindow()
		if err != nil {
			return fmt.Errorf("tacklr: resolve model context window: %w", err)
		}
		opts.MaxWindowSize = uint(size)
	}
	if opts.Brain != nil {
		if err := opts.SearchNamespace.Validate(); err != nil {
			return fmt.Errorf("tacklr: AgentOptions.SearchNamespace is required with Brain: %w", err)
		}
	}
	for i, tool := range opts.Tools {
		if tool == nil {
			return fmt.Errorf("tacklr: AgentOptions.Tools[%d] is nil", i)
		}
	}
	return validateMCP(*opts)
}

// validateMCP checks opts' MCP servers: each one valid, their names
// unique, and a client to connect them.
func validateMCP(opts AgentOptions) error {
	if len(opts.MCPConfigs) > 0 && opts.MCP == nil {
		return errors.New("tacklr: AgentOptions.MCP is required with MCP servers")
	}
	seen := make(map[string]struct{}, len(opts.MCPConfigs))
	for _, config := range opts.MCPConfigs {
		if err := config.Validate(); err != nil {
			return err
		}
		if _, ok := seen[config.Name]; ok {
			return fmt.Errorf("tacklr: duplicate MCP server name %q", config.Name)
		}
		seen[config.Name] = struct{}{}
	}
	return nil
}

// injectBuiltinTools registers the plan, brain and specialist tools.
func (a *Harness) injectBuiltinTools() {
	a.tools = append(a.tools,
		newCreatePlanTool(),
		newEditPlanTool(),
		newCompleteTodoTool(),
		newListPlanTool(),
		askUserChoiceTool,
	)
	if a.opts.Brain != nil {
		a.tools = append(a.tools, newBrainTools(a.opts.Brain, a.scope, a.turn.ID, a.opts.BrainWriteKinds)...)
	}
	if len(a.specialists) > 0 {
		a.tools = append(a.tools, a.spawnTool(), a.listChildrenTool(), a.cancelChildTool())
	}
}

// planningWriteLock blocks write tools until create_plan has set a plan.
func (a *Harness) planningWriteLock(ctx context.Context, inv ToolInvocation, next ToolCallFunc) (ToolOutcome, error) {
	if inv.Tool.access.Allows(WritePermission) && len(inv.CallContext.in.State.Todos) == 0 {
		return ToolOutcome{}, fmt.Errorf("%w: write tools are locked until create_plan establishes a todo list", ErrToolPermissionDenied)
	}
	return next(ctx, inv)
}

func (a *Harness) skillTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "read_skill",
		Description: "Load the full instructions for a skill listed in the skills catalog. Call when that method should shape the current work. Returns the skill body. Fails if the name is not in the catalog.",
		Handler: func(ctx context.Context, args struct {
			Name string `json:"name" desc:"Skill name from the available skills catalog"`
		}) (string, error) {
			skill, err := a.opts.Skills.Read(ctx, args.Name)
			if err != nil {
				return "", err
			}
			return skill.Instructions, nil
		},
	})
}

// resources are what a session's tools keep open for the session's life,
// by key; the harness closes them when it closes. The sandbox tools' warm
// sandbox is the first.
type resources struct {
	mu   sync.Mutex
	open map[string]io.Closer
}

// Resource is what the session's tools keep open under key: the one open
// already, else the one open makes, which stays open until the session's
// harness closes. It fails with open's error, and keeps nothing then.
func (cc *CallContext) Resource(key string, open func() (io.Closer, error)) (io.Closer, error) {
	r := cc.resources
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.open[key]; ok {
		return c, nil
	}
	c, err := open()
	if err != nil {
		return nil, err
	}
	if r.open == nil {
		r.open = map[string]io.Closer{}
	}
	r.open[key] = c
	return c, nil
}

// close closes every resource, and forgets them.
func (r *resources) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, c := range r.open {
		if err := c.Close(); err != nil {
			slog.Warn("session resource close failed", "area", telemetry.AreaHarness, "resource", key, "error", err)
		}
	}
	r.open = nil
}
