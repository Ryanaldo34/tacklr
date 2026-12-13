package tacklr

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	gw "github.com/ryanaldo34/tacklr/internal/wire/gateway"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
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
	Namespace  Namespace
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
	Namespace             Namespace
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
// credentials.refresh with credentials, scope with Scope, authorize with
// Authorize, and fs, which answers the calls of its Filesystems, a
// filesystem it has not being not mounted.
func (b AgentHost) hostHooks(creds credential.Credentials) map[string]hookFunc {
	hooks := map[string]hookFunc{}
	hooks[agenthost.TypeFile] = func(ctx context.Context, e agenthost.Envelope) (any, error) {
		c, data, err := gw.Unpack[gw.FileCall](e.Body)
		if err != nil {
			return nil, fmt.Errorf("%w: %s: %w", ErrInvalid, e.Type, err)
		}
		slot := vfs.Slot{Session: c.Session, Name: c.Mount, Binding: *c.Binding, Token: &vfs.Holder{Credentials: creds, Session: c.Root, Name: c.Mount}}
		r, out := vfs.Serve(ctx, b.Filesystems[c.Binding.Params[mount.ParamFilesystem]], slot, c, data)
		return agenthost.Raw(gw.Pack(r, out)), nil
	}
	if creds != nil {
		hooks[agenthost.TypeCredentialsGet] = func(ctx context.Context, e agenthost.Envelope) (any, error) {
			return hookOf(e, func(r agenthost.CredentialsGet) (any, error) {
				c, err := creds.Get(ctx, r.Root, r.Name)
				return c, err
			})
		}
		hooks[agenthost.TypeCredentialsRefresh] = func(ctx context.Context, e agenthost.Envelope) (any, error) {
			return hookOf(e, func(r agenthost.CredentialsRefresh) (any, error) {
				c, err := creds.Refresh(ctx, r.Root, r.Stale)
				return c, err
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

// serveHost answers the host hook request the engine sends on stream s
// with the hook of hooks of its type, and the engine then ends the
// stream. A request of a hook the agent host does not implement is a
// protocol violation.
func serveHost(ctx context.Context, hooks map[string]hookFunc, s *hostStream) {
	e, err := s.Recv(ctx)
	if err != nil {
		return
	}
	ctx = telemetry.Carrier(e.Trace).Context(ctx)
	hook := hooks[e.Type]
	if hook == nil {
		s.violate(ctx, fmt.Sprintf("the agent host has no host hook %q", e.Type))
		_, _ = s.Recv(ctx)
		return
	}
	body, err := protect(func() (any, error) { return hook(ctx, e) })
	_ = agenthost.Reply(s.Send, telemetry.Inject(ctx), e, body, err)
	_, _ = s.Recv(ctx)
}

// hookOf is fn's result on the body of e, which must decode as a T.
func hookOf[T any](e agenthost.Envelope, fn func(T) (any, error)) (any, error) {
	var body T
	if err := e.Decode(&body); err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrInvalid, e.Type, err)
	}
	return fn(body)
}

// The spans, attributes and events of a credential's get and refresh.
const (
	operationGetCredential     = "get_credential"
	operationRefreshCredential = "refresh_credential"
	attrCredentialProvider     = "tacklr.credential.provider"
	eventAttrCredential        = "credential.name"
)

// traced is creds with a span for each Get (get_credential) and Refresh
// (refresh_credential) in the trace of its ctx: the provider and the
// outcome (ok, expired, error) are the span's, and the credential's name
// and the error go in its log events. No token is ever logged. Nil is
// nil.
func traced(creds credential.Credentials) credential.Credentials {
	if creds == nil {
		return nil
	}
	return tracedCredentials{creds}
}

// tracedCredentials is an agent host's Credentials whose calls are
// traced.
type tracedCredentials struct {
	creds credential.Credentials
}

// Get is the agent host's Get, in a get_credential span.
func (t tracedCredentials) Get(ctx context.Context, session, name string) (credential.Credential, error) {
	ctx, span := telemetry.Tracer().Start(ctx, operationGetCredential)
	defer span.End()
	c, err := t.creds.Get(ctx, session, name)
	span.SetAttributes(attribute.String(attrCredentialProvider, c.Provider))
	credentialOutcome(ctx, span, "credential.get_failed", name, err)
	return c, err
}

// Refresh is the agent host's Refresh, in a refresh_credential span.
func (t tracedCredentials) Refresh(ctx context.Context, session string, stale credential.Credential) (credential.Credential, error) {
	ctx, span := telemetry.Tracer().Start(ctx, operationRefreshCredential, trace.WithAttributes(attribute.String(attrCredentialProvider, stale.Provider)))
	defer span.End()
	c, err := t.creds.Refresh(ctx, session, stale)
	if credentialOutcome(ctx, span, "credential.refresh_failed", stale.Name, err) {
		telemetry.EmitEvent(ctx, "credential.refreshed", attribute.String(eventAttrCredential, stale.Name))
	}
	return c, err
}

// credentialOutcome sets span's outcome for err, and logs failed with
// name and err when it is not nil. It reports whether err is nil.
func credentialOutcome(ctx context.Context, span trace.Span, failed, name string, err error) bool {
	outcome := telemetry.OutcomeOK
	switch {
	case errors.Is(err, credential.ErrExpired):
		outcome = telemetry.OutcomeExpired
	case err != nil:
		outcome = telemetry.OutcomeError
	}
	span.SetAttributes(attribute.String(telemetry.AttrOutcome, outcome))
	if err == nil {
		return true
	}
	span.SetStatus(codes.Error, outcome)
	telemetry.EmitEventSeverity(ctx, failed, log.SeverityWarn, attribute.String(eventAttrCredential, name), attribute.String(telemetry.EventAttrError, err.Error()))
	return false
}
