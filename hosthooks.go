package tacklr

import (
	"context"
	"fmt"
	"slices"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// ScopeRequest is the session whose knowledge scope the engine asks an
// agent host's Scope for: its id, the id of the root of its tree, its
// agent, and its specialist (empty: it runs the agent).
type ScopeRequest struct {
	Session, Root, Agent, Specialist string
}

// KnowledgeScope is the ceiling of a session's knowledge: the namespace
// its knowledge tools reach, which they may only narrow, and the
// principals whose records it reads.
type KnowledgeScope struct {
	Namespace  brain.Namespace
	Principals []string
}

// Authorization is a request of the engine's host API that an agent
// host's Authorize decides: its caller, the action it takes (create,
// prompt, resume, interrupt, close, delete, renewed, status, jobs, head,
// events, subscribe or ingest), the session it names and the root of that
// session's tree, and for an ingest the namespace that narrows the agent
// host's knowledge namespace the file is kept in.
type Authorization struct {
	Caller                AuthCaller
	Action, Session, Root string
	Namespace             brain.Namespace
}

// AuthCaller is who calls the engine's host API: the subject of its
// verified identity and its claims, which the engine's gateway verified,
// or the subject of its client certificate.
type AuthCaller struct {
	Subject string
	Claims  map[string]any
}

// Decision is what an agent host's Authorize decides: allowed, or denied
// with a reason the caller gets.
type Decision struct {
	Allow  bool
	Reason string
}

// hookFunc answers one host hook request e in ctx: its result, or its
// error.
type hookFunc func(ctx context.Context, e agenthost.Envelope) (any, error)

// hostHooks are the host hooks b implements, by the type of their
// request, with creds as its credentials: credentials.get and
// credentials.refresh with credentials, scope with Scope and authorize
// with Authorize.
func (b AgentHost) hostHooks(creds credential.Credentials) map[string]hookFunc {
	hooks := map[string]hookFunc{}
	if creds != nil {
		hooks[agenthost.TypeCredentialsGet] = func(ctx context.Context, e agenthost.Envelope) (any, error) {
			return hookOf(e, func(r agenthost.CredentialsGet) (any, error) {
				c, err := creds.Get(ctx, r.Root, r.Name)
				return agenthost.Credential(c), err
			})
		}
		hooks[agenthost.TypeCredentialsRefresh] = func(ctx context.Context, e agenthost.Envelope) (any, error) {
			return hookOf(e, func(r agenthost.CredentialsRefresh) (any, error) {
				c, err := creds.Refresh(ctx, r.Root, credential.Credential(r.Stale))
				return agenthost.Credential(c), err
			})
		}
	}
	if b.Scope != nil {
		hooks[agenthost.TypeScope] = func(ctx context.Context, e agenthost.Envelope) (any, error) {
			return hookOf(e, func(r agenthost.ScopeRequest) (any, error) {
				scope, err := b.Scope(ctx, ScopeRequest(r))
				return agenthost.ScopeOf(scope), err
			})
		}
	}
	if b.Authorize != nil {
		hooks[agenthost.TypeAuthorize] = func(ctx context.Context, e agenthost.Envelope) (any, error) {
			return hookOf(e, func(r agenthost.Authorize) (any, error) {
				d, err := b.Authorize(ctx, Authorization{Caller: AuthCaller(r.Caller), Action: r.Action, Session: r.Session, Root: r.Root, Namespace: r.Namespace})
				return agenthost.Decision(d), err
			})
		}
	}
	return hooks
}

// implemented is the manifest's host_hooks of hooks.
func implemented(hooks map[string]hookFunc) agenthost.HostHooks {
	return agenthost.HostHooks{
		Credentials: hooks[agenthost.TypeCredentialsGet] != nil,
		Scope:       hooks[agenthost.TypeScope] != nil,
		Authorize:   hooks[agenthost.TypeAuthorize] != nil,
	}
}

// serveHost answers the host hook request the engine sends on stream s
// with the hook of hooks of its type, and the engine then ends the
// stream. A request of a hook the agent host does not implement is a
// protocol violation.
func serveHost(ctx context.Context, hooks map[string]hookFunc, s *hostStream) {
	e, err := s.Recv()
	if err != nil {
		return
	}
	ctx = telemetry.Carrier(e.Trace).Context(ctx)
	reply := agenthost.New(agenthost.TypeViolation, nil, agenthost.Violation{Text: fmt.Sprintf("the agent host has no host hook %q", e.Type)})
	if hook := hooks[e.Type]; hook != nil {
		body, err := hook(ctx, e)
		reply = agenthost.New(agenthost.TypeResult, telemetry.Inject(ctx), body)
		if err != nil {
			reply = agenthost.New(agenthost.TypeError, telemetry.Inject(ctx), wireError(err))
		}
		reply.Re = e.ID
	}
	_ = s.Send(reply)
	_, _ = s.Recv()
}

// HostCredentials is the engine's source of its users' credentials: the
// credentials host hook of the active registration's agent host, which it
// waits for. Each Get and Refresh is one host stream, and it keeps
// nothing; the token lives only in what reads it (a connection, a
// folder's credential.Holder). An agent host with no credentials hook has
// none: every read is credential.ErrExpired. A user the agent host has no
// credential for, or who must reconnect, is credential.ErrExpired; any
// other error is transient, registry.ErrLost among them.
type HostCredentials struct {
	Registry *registry.Server
}

// Get implements credential.Credentials.
func (c HostCredentials) Get(ctx context.Context, root, name string) (credential.Credential, error) {
	var got agenthost.Credential
	err := c.ask(ctx, agenthost.TypeCredentialsGet, agenthost.CredentialsGet{Root: root, Name: name}, &got)
	return credential.Credential(got), err
}

// Refresh implements credential.Credentials.
func (c HostCredentials) Refresh(ctx context.Context, root string, stale credential.Credential) (credential.Credential, error) {
	var got agenthost.Credential
	err := c.ask(ctx, agenthost.TypeCredentialsRefresh, agenthost.CredentialsRefresh{Root: root, Stale: agenthost.Credential(stale)}, &got)
	return credential.Credential(got), err
}

// ask asks the active registration's agent host the credentials hook typ
// with body, and decodes its credential into out (credentialHook).
func (c HostCredentials) ask(ctx context.Context, typ string, body, out any) error {
	reg, err := c.Registry.Current(ctx)
	if err != nil {
		return err
	}
	return credentialHook(ctx, reg, typ, body, out)
}

// credentialHook asks reg's agent host the credentials hook typ with
// body, and decodes its credential into out. An agent host with no
// credentials hook has none: every read is credential.ErrExpired.
func credentialHook(ctx context.Context, reg *registry.Registration, typ string, body, out any) error {
	if !reg.Manifest.HostHooks.Credentials {
		return credential.ErrExpired
	}
	return hostHook(ctx, reg, typ, body, out)
}

// TurnScope is the knowledge scope of turn's session for its turn, of
// reg's agent host: its scope hook's answer, else its knowledge's
// namespace and principals; none for an agent host with no knowledge. It
// fails with the hook's error.
func TurnScope(ctx context.Context, reg *registry.Registration, turn Turn) (brain.Scope, error) {
	k := reg.Manifest.Knowledge
	switch {
	case k == nil:
		return brain.Scope{}, nil
	case !reg.Manifest.HostHooks.Scope:
		return brain.Scope{Namespace: k.Namespace.Clone(), Principals: slices.Clone(k.Principals)}, nil
	}
	var got agenthost.ScopeOf
	err := hostHook(ctx, reg, agenthost.TypeScope, agenthost.ScopeRequest{Session: turn.ID, Root: turn.Root, Agent: turn.Agent, Specialist: turn.Specialist}, &got)
	return brain.Scope{Namespace: got.Namespace, Principals: got.Principals}, err
}

// HostAuthorize is what the authorize hook of reg's agent host decides of
// a: allowed for an agent host with none. It fails with the hook's error.
func HostAuthorize(ctx context.Context, reg *registry.Registration, a Authorization) (Decision, error) {
	if !reg.Manifest.HostHooks.Authorize {
		return Decision{Allow: true}, nil
	}
	var got agenthost.Decision
	err := hostHook(ctx, reg, agenthost.TypeAuthorize, agenthost.Authorize{Caller: agenthost.Caller(a.Caller), Action: a.Action, Session: a.Session, Root: a.Root, Namespace: a.Namespace}, &got)
	return Decision(got), err
}
