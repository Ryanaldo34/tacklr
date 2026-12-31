package engine

import (
	"cmp"
	"context"
	"slices"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	gw "github.com/ryanaldo34/tacklr/internal/wire/gateway"
)

// hostCredentials is the engine's source of its users' credentials: the
// credentials host hook of the active registration's agent host, which it
// waits for. Each Get and Refresh is one host stream, and it keeps
// nothing; the token lives only in what reads it (a connection, a
// folder's token holder on a supervisor). An agent host with no credentials hook has
// none: every read is fault.ErrAuthExpired. A user the agent host has no
// credential for, or who must reconnect, is fault.ErrAuthExpired; any
// other error is transient, registry.ErrLost among them.
type hostCredentials struct {
	Registry *registry.Server
}

// Get implements sandbox.Credentials.
func (c hostCredentials) Get(ctx context.Context, root, name string) (agenthost.Credential, error) {
	var got agenthost.Credential
	err := c.ask(ctx, agenthost.TypeCredentialsGet, agenthost.CredentialsGet{Root: root, Name: name}, &got)
	return got, err
}

// Refresh implements sandbox.Credentials.
func (c hostCredentials) Refresh(ctx context.Context, root string, stale agenthost.Credential) (agenthost.Credential, error) {
	var got agenthost.Credential
	err := c.ask(ctx, agenthost.TypeCredentialsRefresh, agenthost.CredentialsRefresh{Root: root, Stale: stale}, &got)
	return got, err
}

// ask asks the active registration's agent host the credentials hook typ
// with body, and decodes its credential into out. An agent host with no
// credentials hook has none: every read is fault.ErrAuthExpired.
func (c hostCredentials) ask(ctx context.Context, typ string, body, out any) error {
	reg, err := c.Registry.Current(ctx)
	switch {
	case err != nil:
		return err
	case !reg.Manifest.HostHooks.Credentials:
		return fault.ErrAuthExpired
	}
	return hostHook(ctx, reg, typ, body, out)
}

// hostFiles answers the calls of the folders the agent host serves: the
// file host hook of the active registration's agent host, which it waits
// for. Each call is one host stream, and it keeps nothing.
type hostFiles struct {
	Registry *registry.Server
}

// File implements sandbox.Files: a hook that could not be asked, or
// whose answer is no file result, answers with its error, registry.ErrLost
// among them.
func (f hostFiles) File(ctx context.Context, c gw.FileCall, data []byte) (gw.FileResult, []byte) {
	var raw agenthost.Raw
	reg, err := f.Registry.Current(ctx)
	if err == nil {
		err = hostHook(ctx, reg, agenthost.TypeFile, agenthost.Raw(gw.Pack(c, data)), &raw)
	}
	r, out, unpackErr := gw.Unpack[gw.FileResult](raw)
	if err = cmp.Or(err, unpackErr); err != nil {
		return gw.FileResult{Error: &gw.Error{Message: err.Error()}}, nil
	}
	return r, out
}

// turnScope is the knowledge scope of turn's session for its turn, of
// reg's agent host: its scope hook's answer, else its knowledge's
// namespace and principals; none for an agent host with no knowledge. It
// fails with the hook's error, and with the brain's for an invalid
// namespace.
func turnScope(ctx context.Context, reg *registry.Registration, turn turn) (brain.Scope, error) {
	k := reg.Manifest.Knowledge
	switch {
	case k == nil:
		return brain.Scope{}, nil
	case !reg.Manifest.HostHooks.Scope:
		return brain.NewScope(k.Namespace.Clone(), slices.Clone(k.Principals), "")
	}
	var got agenthost.ScopeOf
	if err := hostHook(ctx, reg, agenthost.TypeScope, agenthost.ScopeRequest{Session: turn.ID, Root: turn.Root, Agent: turn.Agent, Specialist: turn.Specialist}, &got); err != nil {
		return brain.Scope{}, err
	}
	return brain.NewScope(got.Namespace, got.Principals, "")
}

// hostAuthorize is what the authorize hook of reg's agent host decides of
// a: allowed for an agent host with none. It fails with the hook's error.
func hostAuthorize(ctx context.Context, reg *registry.Registration, a agenthost.Authorize) (agenthost.Decision, error) {
	if !reg.Manifest.HostHooks.Authorize {
		return agenthost.Decision{Allow: true}, nil
	}
	var got agenthost.Decision
	err := hostHook(ctx, reg, agenthost.TypeAuthorize, a, &got)
	return got, err
}
