package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/mcp"
	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/sandbox"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// profile is a model a session runs on: its client, its context window in
// tokens, and how a request, and a count of its tokens, runs again when it
// fails (see verdict). Zero Attempts is 3.
type profile struct {
	Model  model.Model
	Window uint
	Retry  agenthost.Retry
}

// retry is Retry with its default Attempts.
func (p profile) retry() agenthost.Retry {
	r := p.Retry
	r.Attempts = cmp.Or(r.Attempts, 3)
	return r
}

// turn is the session a harness runs the agent for.
type turn struct {
	// ID is the session's id, and Root the id of the root of its tree:
	// the session whose credentials it uses; Parent is the session that
	// started it, if any.
	ID, Root, Parent string
	// Agent is the agent host's agent the session's tree runs, by name;
	// empty is the agent host's default agent.
	Agent string
	// Specialist is the agent host's specialist the session runs, by
	// name; empty runs the agent.
	Specialist string
	// MCP are the session's own MCP servers, besides the agent's.
	MCP []session.MCPServer
}

// registered is an agent host's registration with what the engine built
// from its manifest and secrets for its sessions: the client of each of
// its models, by name; its brain (nil: none), which its knowledge hooks
// reach and which keeps the messages leaving a session's window for
// search; its sandbox client (nil: none), which its scripts run on,
// each session's on a worker of its own; and the engine's source of its
// users' credentials, the agent host's credentials hook
// (hostCredentials), which an MCP server with a Credential connects with.
type registered struct {
	*registry.Registration
	Models      map[string]model.Model
	Brain       *brain.Engine
	Sandbox     *sandbox.Client
	Credentials sandbox.Credentials
}

// harness builds the harness of turn's session: it runs turn's agent, or
// the specialist of the agent host the session runs, with its system
// prompt, its model profile and its tools, built-ins included, which run in the
// agent host, and the specialists it may spawn. It connects the MCP
// servers of turn's agent and the session's own, a server with a
// Credential with the token the turn's Credentials give for the root
// session. It fails with ErrNotFound naming the agent host when it has no
// such agent or specialist, with fault.ErrInvalid for MCP servers that are not
// valid or share a name, and for a model profile with no window whose
// model reports none, and with the error of a server it cannot connect or
// whose credential it cannot read.
func (r *registered) harness(ctx context.Context, turn turn) (*harness, error) {
	m := r.Manifest
	agent, spec, err := m.Session(turn.Agent, turn.Specialist)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", fault.ErrNotFound, err)
	}
	profile, err := r.profile(spec.Model)
	if err != nil {
		return nil, err
	}
	servers, retries := hostedServers(r.Registration, agent)
	servers = slices.Concat(servers, turn.MCP)
	if err := checkMCP(servers); err != nil {
		return nil, err
	}
	host := &hosted{reg: r.Registration, brain: r.Brain,
		info: agenthost.Session{ID: turn.ID, Root: turn.Root, Parent: turn.Parent, Agent: agent.Name, Specialist: turn.Specialist}}
	if m.Sandbox {
		host.sandbox = sandbox.NewWarm(r.Sandbox, turn.ID, turn.Root)
	}
	mcpTools, mcpClose, err := connectMCP(ctx, servers, retries, turn.Root, r.Credentials)
	if err != nil {
		return nil, err
	}
	var prompt strings.Builder
	for _, s := range spec.Prompt {
		fmt.Fprintln(&prompt, s.Text)
	}
	specialists := map[string][]mount.Binding{}
	for _, name := range spec.Specialists {
		_, s, _ := m.Session(agent.Name, name)
		specialists[name] = s.Mounts
	}
	h := newHarness(turn, cmp.Or(turn.Specialist, agent.Name), slices.Concat(host.tools(spec), mcpTools), specialists, profile, prompt.String())
	h.planLock = turn.Specialist == "" && agent.PlanLock
	h.mcpClose, h.sandbox = mcpClose, host.sandbox
	return h, nil
}

// profile is the model profile of r's manifest named name: its client,
// its window (zero: the model's), and its retry. It fails with fault.ErrInvalid
// when it has no window and the model reports none.
func (r *registered) profile(name string) (profile, error) {
	i := slices.IndexFunc(r.Manifest.Models, func(m agenthost.Model) bool { return m.Name == name })
	m, p := r.Manifest.Models[i], profile{Model: r.Models[name], Window: uint(r.Manifest.Models[i].Window)}
	if m.Retry != nil {
		p.Retry = *m.Retry
	}
	if p.Window == 0 {
		window, err := p.Model.MaxContextWindow()
		if err != nil {
			return p, fmt.Errorf("%w: model profile %q has no window and its model reports none (%w): set the profile's window", fault.ErrInvalid, name, err)
		}
		p.Window = uint(window)
	}
	return p, nil
}

// checkMCP fails with fault.ErrInvalid for MCP servers that are not valid or
// share a name.
func checkMCP(servers []session.MCPServer) error {
	seen := make(map[string]struct{}, len(servers))
	for _, config := range servers {
		if err := config.Validate(); err != nil {
			return fmt.Errorf("%w: %w", fault.ErrInvalid, err)
		}
		if _, ok := seen[config.Name]; ok {
			return fmt.Errorf("%w: duplicate MCP server name %q", fault.ErrInvalid, config.Name)
		}
		seen[config.Name] = struct{}{}
	}
	return nil
}

// connectMCP connects servers for a session of the tree root and is their
// tools, each call one side effect run again as retries says for its
// server, and the func that closes them. A server with a Credential
// connects with the token of its credential, which creds give for root.
// It fails with the error of a credential it cannot read, an expiry
// naming it, or of the servers it cannot connect.
func connectMCP(ctx context.Context, servers []session.MCPServer, retries map[string]agenthost.Retry, root string, creds sandbox.Credentials) ([]*tool, func(), error) {
	if len(servers) == 0 {
		return nil, nil, nil
	}
	servers = slices.Clone(servers)
	for i, srv := range servers {
		if srv.Credential == "" {
			continue
		}
		name := session.MCPCredential(srv.Name)
		c, err := creds.Get(ctx, root, name)
		if err != nil {
			return nil, nil, fault.Named(name, err)
		}
		servers[i] = withToken(srv, c.Token)
	}
	found, closeAll, err := mcp.Connect(ctx, servers)
	if err != nil {
		return nil, nil, err
	}
	tools := make([]*tool, len(found))
	for i, t := range found {
		retry := retries[t.Server]
		tools[i] = &tool{
			name:        t.Name,
			description: t.Description,
			namespace:   t.Server,
			parameters:  t.Schema,
			handler: func(_ context.Context, args json.RawMessage, cc *callContext) (string, error) {
				return cc.sideEffect("call", retry, func(ctx context.Context) (string, error) {
					return t.Call(ctx, args)
				})
			},
		}
	}
	return tools, func() { _ = closeAll() }, nil
}

// withToken is srv with token in the header its Credential names, where
// Authorization gets "Bearer <token>". srv is not modified.
func withToken(srv session.MCPServer, token string) session.MCPServer {
	if strings.EqualFold(srv.Credential, "Authorization") {
		token = "Bearer " + token
	}
	srv.Headers = append(slices.Clone(srv.Headers), session.MCPHeader{Name: srv.Credential, Value: token})
	return srv
}
