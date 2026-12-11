package harness

import (
	"context"
	"slices"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
)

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
func HostAuthorize(ctx context.Context, reg *registry.Registration, a agenthost.Authorize) (agenthost.Decision, error) {
	if !reg.Manifest.HostHooks.Authorize {
		return agenthost.Decision{Allow: true}, nil
	}
	var got agenthost.Decision
	err := hostHook(ctx, reg, agenthost.TypeAuthorize, a, &got)
	return got, err
}
