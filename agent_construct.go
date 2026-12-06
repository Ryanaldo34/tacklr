package tacklr

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"sync"

	"go.opentelemetry.io/otel/metric"

	"github.com/ryanaldo34/tacklr/brain"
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
	// ModelRetry is how a model request, and a count of its tokens, runs
	// again when it fails (see Retry). Zero Attempts is 3, and nil RetryOn
	// is KindNetwork and KindRefused: a content filter often clears.
	ModelRetry Retry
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
	// MCPMiddleware is the middleware of each of MCPConfigs' servers, by
	// its name: each tool of the server runs it (see Middleware). A name
	// that is none of MCPConfigs' fails NewAgent.
	MCPMiddleware map[string][]Middleware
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
	// A job's session id is {parent}/j/{name}/{unique}, so the host can
	// give a job its parent's scope. An error fails the step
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
// process runs: the options, the skills' catalog, and every specialist of
// its tree with the options its sessions run with. Harness builds one
// session's harness from it.
type Agent struct {
	opts   AgentOptions
	skills []skills.Summary
	// specialists are every specialist of the agent's tree, by its name,
	// which is unique in the tree.
	specialists map[string]specialist
	// parks counts the calls that ask their user, by the kind of ask.
	parks metric.Int64Counter
}

// specialist is a specialist of the tree and the options its sessions run
// with: a model specialist's own on the agent's world, and for a Run
// specialist the agent's without its tools and specialists.
type specialist struct {
	*Specialist
	opts AgentOptions
}

// NewAgent checks opts and builds the agent: MaxWindowSize from the model
// when it is zero, the skills' catalog, and each specialist of the tree.
// It fails naming the option that is wrong, for a specialist that is not
// valid or whose name another specialist of the tree has, and with the
// skills provider's error.
func NewAgent(ctx context.Context, opts AgentOptions) (*Agent, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	parks, _ := telemetry.Meter().Int64Counter("tacklr.park.total", metric.WithDescription("Tool calls that asked their user, by the kind of ask"))
	a := &Agent{specialists: map[string]specialist{}, parks: parks}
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
	return a, nil
}

// modelRetry is ModelRetry with its defaults.
func (opts AgentOptions) modelRetry() Retry {
	r := opts.ModelRetry
	r.Attempts = cmp.Or(r.Attempts, 3)
	if r.RetryOn == nil {
		r.RetryOn = []ErrorKind{KindNetwork, KindRefused}
	}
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
// options as the host gave them.
func (a *Agent) add(base AgentOptions, specs []*Specialist) error {
	for _, spec := range specs {
		switch {
		case spec == nil:
			return errors.New("tacklr: Specialist must not be nil")
		case spec.Name == "":
			return errors.New("tacklr: Specialist.Name is required")
		case (spec.Model == nil) == (spec.Run == nil):
			return fmt.Errorf("tacklr: Specialist %s needs exactly one of Model and Run", spec.Name)
		}
		if _, ok := a.specialists[spec.Name]; ok {
			return fmt.Errorf("tacklr: duplicate Specialist name %s", spec.Name)
		}
		so := a.opts
		so.SystemPrompt, so.Tools, so.Specialists = "", nil, nil
		if spec.Model != nil {
			so = base
			so.SystemPrompt, so.Model, so.Tools, so.Specialists = spec.Instructions, spec.Model, slices.Clone(spec.Tools), spec.Specialists
			err := so.Validate()
			if err == nil {
				so, err = sized(so)
			}
			if err != nil {
				return fmt.Errorf("specialist %s: %w", spec.Name, err)
			}
		}
		a.specialists[spec.Name] = specialist{Specialist: spec, opts: so}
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

// Check checks a session's request before it reaches the session: the
// specialist it runs, which must be one of the agent's (empty runs the
// agent), and its own MCP servers, each valid and named apart from each
// other and from the agent's. It fails with ErrInvalid.
func (a *Agent) Check(specialist string, servers []session.MCPServer) error {
	opts := a.opts
	if specialist != "" {
		s, ok := a.specialists[specialist]
		if !ok {
			return fmt.Errorf("%w: specialist %q is not one of the agent's", ErrInvalid, specialist)
		}
		opts = s.opts
	}
	opts.MCPConfigs = slices.Concat(opts.MCPConfigs, servers)
	return validateMCP(opts)
}

// Harness builds the harness of turn's session: a specialist session runs
// its specialist. It connects the agent's MCP servers and the session's;
// a server that does not answer is skipped. It fails with SessionScope's
// error. Check the turn first.
func (a *Agent) Harness(ctx context.Context, turn Turn) (*Harness, error) {
	opts := a.opts
	var run func(ctx context.Context, task string) (string, error)
	if turn.Specialist != "" {
		spec, ok := a.specialists[turn.Specialist]
		if !ok {
			return nil, fmt.Errorf("%w: specialist %q", ErrNotFound, turn.Specialist)
		}
		opts, run = spec.opts, spec.Run
	}
	opts.MCPConfigs = slices.Concat(opts.MCPConfigs, turn.MCP)
	scope, err := opts.sessionScope(ctx, turn.ID)
	if err != nil {
		return nil, err
	}
	opts.SearchNamespace, opts.SearchPrincipals = scope.Namespace, scope.Principals
	h := &Harness{
		opts:           opts,
		turn:           turn,
		agent:          a.Label(turn.Specialist),
		run:            run,
		scope:          brain.Scope{Namespace: scope.Namespace.Clone(), Principals: slices.Clone(scope.Principals)},
		tools:          a.tools(opts, scope, turn.ID),
		skillSummaries: a.skills,
		resources:      &resources{},
		parks:          a.parks,
	}
	h.initMCP(ctx)
	return h, nil
}

// NewHarness builds the harness of opts for turn's session: NewAgent,
// Agent.Check and Agent.Harness, for a host that runs one session.
func NewHarness(ctx context.Context, opts AgentOptions, turn Turn) (*Harness, error) {
	a, err := NewAgent(ctx, opts)
	if err == nil {
		err = a.Check(turn.Specialist, turn.MCP)
	}
	if err != nil {
		return nil, err
	}
	return a.Harness(ctx, turn)
}

// tools are the tools of a harness of opts for session id with scope: the
// host's, read_skill when the agent has skills, the plan tools, the brain
// tools when it has a brain, and the job tools when it has specialists.
func (a *Agent) tools(opts AgentOptions, scope brain.Scope, id string) []*Tool {
	tools := slices.Clone(opts.Tools)
	if len(a.skills) > 0 {
		tools = append(tools, skillTool(opts.Skills))
	}
	tools = append(tools, newCreatePlanTool(), newEditPlanTool(), newCompleteTodoTool(), newListPlanTool(), askUserTool)
	if opts.Brain != nil {
		tools = append(tools, newBrainTools(opts.Brain, scope, id, opts.BrainWriteKinds)...)
	}
	if len(opts.Specialists) > 0 {
		tools = append(tools, spawnTool(), listChildrenTool(), cancelChildTool())
	}
	return tools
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
	if k.Messages != nil {
		return a.opts.Brain.SaveSessionMessages(ctx, k.Scope.Namespace, k.Session, k.ID, k.Messages)
	}
	_, err := a.opts.Brain.Save(ctx, k.Scope, brain.Object{
		ID:         k.ID,
		Kind:       KindEpisode,
		Title:      "specialist",
		Content:    k.Episode,
		Namespace:  k.Scope.Namespace,
		Properties: map[string]any{"session_id": k.Session},
	})
	return err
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
// with Brain, no nil tool, valid MCP servers named apart, and
// MCPMiddleware and MCPRetry only for them. It changes nothing and makes no call.
func (opts AgentOptions) Validate() error {
	if opts.Model == nil {
		return fmt.Errorf("tacklr: AgentOptions.Model is required")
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
	known := func(name string) bool {
		return slices.ContainsFunc(opts.MCPConfigs, func(c session.MCPServer) bool { return c.Name == name })
	}
	for name := range opts.MCPMiddleware {
		if !known(name) {
			return fmt.Errorf("tacklr: AgentOptions.MCPMiddleware: %q is none of MCPConfigs' servers", name)
		}
	}
	for name := range opts.MCPRetry {
		if !known(name) {
			return fmt.Errorf("tacklr: AgentOptions.MCPRetry: %q is none of MCPConfigs' servers", name)
		}
	}
	return validateMCP(opts)
}

// validateMCP checks opts' MCP servers: each one valid, their names
// unique, and a client to connect them. It fails with ErrInvalid.
func validateMCP(opts AgentOptions) error {
	if len(opts.MCPConfigs) > 0 && opts.MCP == nil {
		return fmt.Errorf("%w: AgentOptions.MCP is required with MCP servers", ErrInvalid)
	}
	seen := make(map[string]struct{}, len(opts.MCPConfigs))
	for _, config := range opts.MCPConfigs {
		if err := config.Validate(); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalid, err)
		}
		if _, ok := seen[config.Name]; ok {
			return fmt.Errorf("%w: duplicate MCP server name %q", ErrInvalid, config.Name)
		}
		seen[config.Name] = struct{}{}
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

// resources are what a session's tools keep open for the session's life,
// by key and type; the harness closes them when it closes. The sandbox
// tools' warm sandbox is the first.
type resources struct {
	mu   sync.Mutex
	open map[resourceKey]io.Closer
}

// resourceKey names a resource: its key and its type.
type resourceKey struct {
	name string
	typ  reflect.Type
}

// Resource is what the session's tools keep open as a T under key: the one
// open already, else the one open makes, which stays open until the
// session's harness closes. It fails with open's error, and keeps nothing
// then.
func Resource[T io.Closer](cc *CallContext, key string, open func() (T, error)) (T, error) {
	r := cc.resources
	r.mu.Lock()
	defer r.mu.Unlock()
	k := resourceKey{name: key, typ: reflect.TypeFor[T]()}
	if c, ok := r.open[k].(T); ok {
		return c, nil
	}
	c, err := open()
	if err != nil {
		return c, err
	}
	if r.open == nil {
		r.open = map[resourceKey]io.Closer{}
	}
	r.open[k] = c
	return c, nil
}

// close closes every resource, and forgets them.
func (r *resources) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, c := range r.open {
		if err := c.Close(); err != nil {
			slog.Warn("session resource close failed", "area", telemetry.AreaHarness, "resource", key.name, "error", err)
		}
	}
	r.open = nil
}
