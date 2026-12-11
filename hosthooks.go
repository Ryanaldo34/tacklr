package tacklr

import (
	"context"
	"fmt"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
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
	Namespace  knowledge.Namespace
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
	Namespace             knowledge.Namespace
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
			reply = agenthost.New(agenthost.TypeError, telemetry.Inject(ctx), agenthost.ErrorOf(err))
		}
		reply.Re = e.ID
	}
	_ = s.Send(reply)
	_, _ = s.Recv()
}

// hookOf is fn's result on the body of e, which must decode as a T.
func hookOf[T any](e agenthost.Envelope, fn func(T) (any, error)) (any, error) {
	var body T
	if err := e.Decode(&body); err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrInvalid, e.Type, err)
	}
	return fn(body)
}
