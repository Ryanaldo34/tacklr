package tacklr

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/sandbox"
	"github.com/ryanaldo34/tacklr/session"
)

// Profile is a model a session runs on: its client, its context window in
// tokens, and how a request, and a count of its tokens, runs again when it
// fails (see Retry). Zero Attempts is 3.
type Profile struct {
	Model  model.Model
	Window uint
	Retry  Retry
}

// retry is Retry with its default Attempts.
func (p Profile) retry() Retry {
	r := p.Retry
	r.Attempts = cmp.Or(r.Attempts, 3)
	return r
}

// Turn is the session a harness runs the agent for.
type Turn struct {
	// ID is the session's id, and Root the id of the root of its tree:
	// the session whose credentials it uses (empty: ID); Parent is the
	// session that started it, if any.
	ID, Root, Parent string
	// Agent is the agent host's agent the session's tree runs, by name;
	// empty is the agent host's default agent.
	Agent string
	// Specialist is the agent host's specialist the session runs, by
	// name; empty runs the agent.
	Specialist string
	// MCP are the session's own MCP servers, besides the agent's.
	MCP []session.MCPServer
	// Credentials is the host's source of its users' credentials: side
	// effects read them (Attempt.Credential), and an MCP server with a
	// Credential connects with its own. Nil has none.
	Credentials credential.Credentials
}

// Registered is an agent host's registration with what the engine built
// from its manifest and secrets for its sessions: the client of each of
// its models, by name; its brain (nil: none), which its knowledge hooks
// reach and which keeps the messages leaving a session's window for
// search; its sandbox client (nil: none), which its scripts run on, each
// session's on a worker of its own; and the client that connects MCP
// servers.
type Registered struct {
	*registry.Registration
	Models  map[string]model.Model
	Brain   *brain.Engine
	Sandbox *sandbox.Client
	MCP     session.MCPClient
}

// Harness builds the harness of turn's session: it runs turn's agent, or
// the specialist of the agent host the session runs, with its system
// prompt, its model profile and its tools, built-ins included, which run in the
// agent host, and the specialists it may spawn. It connects the MCP
// servers of turn's agent and the session's own, a server with a
// Credential with the token the turn's Credentials give for the root
// session. It fails with ErrNotFound naming the agent host when it has no
// such agent or specialist, with ErrInvalid for MCP servers that are not
// valid or share a name, and for a model profile with no window whose
// model reports none, and with the error of a server it cannot connect or
// whose credential it cannot read.
func (r *Registered) Harness(ctx context.Context, turn Turn) (*Harness, error) {
	turn.Root = cmp.Or(turn.Root, turn.ID)
	m := r.Manifest
	agent, spec, err := m.Session(turn.Agent, turn.Specialist)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotFound, err)
	}
	profile, err := r.profile(spec.Model)
	if err != nil {
		return nil, err
	}
	servers, retries := hostedServers(r.Registration, agent)
	servers = slices.Concat(servers, turn.MCP)
	if err := CheckMCP(servers); err != nil {
		return nil, err
	}
	host := &hosted{reg: r.Registration, brain: r.Brain,
		info: agenthost.Session{ID: turn.ID, Root: turn.Root, Parent: turn.Parent, Agent: agent.Name, Specialist: turn.Specialist}}
	var scope *brain.Scope
	if k := m.Knowledge; k != nil {
		host.scope = brain.Scope{Namespace: k.Namespace.Clone(), Principals: slices.Clone(k.Principals)}
		scope = &host.scope
	}
	if m.Sandbox {
		host.sandbox = sandbox.NewWarm(r.Sandbox, turn.ID, turn.Root)
	}
	runner := NewToolRunner(turn, cmp.Or(turn.Specialist, agent.Name), host.tools(spec), spec.Specialists...)
	runner.planLock = turn.Specialist == "" && agent.PlanLock
	mcpTools, mcpClose, err := connectMCP(ctx, r.MCP, servers, retries, runner.turn)
	if err != nil {
		return nil, err
	}
	runner.tools = append(runner.tools, mcpTools...)
	h := newHarness(runner, profile, agenthost.Join(spec.Prompt), scope)
	h.mcpClose, h.sandbox = mcpClose, host.sandbox
	return h, nil
}

// profile is the model profile of r's manifest named name: its client,
// its window (zero: the model's), and its retry. It fails with ErrInvalid
// when it has no window and the model reports none.
func (r *Registered) profile(name string) (Profile, error) {
	i := slices.IndexFunc(r.Manifest.Models, func(m agenthost.Model) bool { return m.Name == name })
	m, p := r.Manifest.Models[i], Profile{Model: r.Models[name], Window: uint(r.Manifest.Models[i].Window)}
	if m.Retry != nil {
		p.Retry = retryOf(*m.Retry)
	}
	if p.Window == 0 {
		window, err := p.Model.MaxContextWindow()
		if err != nil {
			return p, fmt.Errorf("%w: models[%d].window is not set: %w", ErrInvalid, i, err)
		}
		p.Window = uint(window)
	}
	return p, nil
}

// CheckMCP fails with ErrInvalid for MCP servers that are not valid or
// share a name.
func CheckMCP(servers []session.MCPServer) error {
	seen := make(map[string]struct{}, len(servers))
	for _, config := range servers {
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

// connectMCP connects servers with client for turn and is their tools,
// each call one side effect run again as retries says for its server, and
// the func that closes them. A server with a Credential connects with the
// token of its credential, which turn's Credentials give for the root
// session (none: it expired). It fails with the error of a credential it
// cannot read, an expiry naming it, or of the servers it cannot connect.
func connectMCP(ctx context.Context, client session.MCPClient, servers []session.MCPServer, retries map[string]Retry, turn Turn) ([]*Tool, func(), error) {
	if len(servers) == 0 {
		return nil, nil, nil
	}
	servers = slices.Clone(servers)
	for i, srv := range servers {
		if srv.Credential == "" {
			continue
		}
		name := session.MCPCredential(srv.Name)
		if turn.Credentials == nil {
			return nil, nil, credential.Named(name, credential.ErrExpired)
		}
		c, err := turn.Credentials.Get(ctx, turn.Root, name)
		if err != nil {
			return nil, nil, credential.Named(name, err)
		}
		servers[i] = srv.WithToken(c.Token)
	}
	found, closeAll, err := client.Connect(ctx, servers)
	if err != nil {
		return nil, nil, err
	}
	tools := make([]*Tool, len(found))
	for i, t := range found {
		retry := retries[t.Server]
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
