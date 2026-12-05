package tacklr

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/ryanaldo34/tacklr/session"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/skills"
)

// AgentOptions is the one agent, and the argument to NewHarness with the
// session it runs for.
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
	// MCP connects the harness to MCPConfigs (package mcp). It is
	// required when there are MCP servers.
	MCP        session.MCPClient
	MCPConfigs []session.MCPServer
	// MCPCredentialResolver resolves durable references immediately before
	// connection. Inline client credentials remain session-scoped.
	MCPCredentialResolver session.MCPCredentialResolver
	// Specialists are the jobs a session may start: model specialists and
	// Run funcs, by name.
	Specialists []*Specialist
	// ToolInterceptors wrap each tool call (outermost first). Built-in
	// planning lock and OnCall middleware are installed after these.
	// Hosts cannot omit the planning lock; specialist sessions skip it.
	ToolInterceptors []ToolInterceptor
	// AllowTools are tools (by the name the model calls them, namespace__name
	// for a namespaced tool) that run without a permission prompt. A user's
	// reject-always still wins. An unknown name fails construction.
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
	// before NewHarness. The harness does not construct backends.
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
	// MaxJobs is how many jobs the session may run at once (zero: no
	// limit).
	MaxJobs int
}

// NewHarness builds the Harness of opts for turn's session. A specialist
// session runs its specialist on the agent's world. Hosts use the engine.
func NewHarness(ctx context.Context, opts AgentOptions, turn Turn) (*Harness, error) {
	if turn.Specialist != "" {
		spec := FindSpecialist(opts.Specialists, turn.Specialist)
		if spec == nil {
			return nil, fmt.Errorf("%w: specialist %q", ErrNotFound, turn.Specialist)
		}
		opts.SystemPrompt, opts.Model, opts.Tools, opts.Specialists = spec.Instructions, spec.Model, slices.Clone(spec.Tools), spec.Specialists
	}
	scope, err := opts.sessionScope(ctx, turn.ID)
	if err != nil {
		return nil, err
	}
	opts.SearchNamespace, opts.SearchPrincipals = scope.Namespace, scope.Principals
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	h := &Harness{
		opts:        opts,
		turn:        turn,
		scope:       brain.Scope{Namespace: opts.SearchNamespace.Clone(), Principals: slices.Clone(opts.SearchPrincipals)},
		tools:       opts.Tools,
		specialists: make(map[string]*Specialist),
	}
	chain := slices.Clone(opts.ToolInterceptors)
	if turn.Specialist == "" {
		chain = append(chain, h.planningWriteLock)
	}
	h.toolRunner = newToolRunner(append(chain, h.onCall)...)
	if err := h.finishInit(ctx); err != nil {
		h.Close()
		return nil, err
	}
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
func ForgetSession(ctx context.Context, opts AgentOptions, id string) error {
	if opts.Brain == nil {
		return nil
	}
	scope, err := opts.sessionScope(ctx, id)
	if err != nil {
		return err
	}
	return opts.Brain.Erase(ctx, brain.Scope{Namespace: scope.Namespace.ForSession(id)})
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
	if len(opts.MCPConfigs) > 0 && opts.MCP == nil {
		return errors.New("tacklr: AgentOptions.MCP is required with MCP servers")
	}
	seenMCP := make(map[string]struct{}, len(opts.MCPConfigs))
	for i := range opts.MCPConfigs {
		config := opts.MCPConfigs[i]
		if err := config.Validate(); err != nil {
			return err
		}
		if _, ok := seenMCP[config.Name]; ok {
			return fmt.Errorf("tacklr: duplicate MCP server name %q", config.Name)
		}
		seenMCP[config.Name] = struct{}{}
		if config.CredentialRef != "" && opts.MCPCredentialResolver == nil {
			return fmt.Errorf("tacklr: MCP credential resolver is required for server %q", config.Name)
		}
	}
	return nil
}

func (h *Harness) finishInit(ctx context.Context) error {
	if err := h.initSkills(ctx); err != nil {
		return fmt.Errorf("initialize skills: %w", err)
	}
	h.initMCP(ctx)
	if err := h.initSpecialists(h.opts.Specialists); err != nil {
		return err
	}
	h.injectBuiltinTools()
	for _, name := range h.opts.AllowTools {
		if !slices.ContainsFunc(h.tools, func(t *Tool) bool { return t.QualifiedName() == name }) {
			return fmt.Errorf("tacklr: AgentOptions.AllowTools: %q is not a registered tool", name)
		}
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

func (a *Harness) initSkills(ctx context.Context) error {
	if a.opts.Skills == nil {
		return nil
	}
	listed, err := a.opts.Skills.List(ctx)
	if err != nil {
		return err
	}
	a.skillSummaries = listed
	if len(listed) > 0 {
		a.tools = append(a.tools, a.skillTool())
	}
	return nil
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
