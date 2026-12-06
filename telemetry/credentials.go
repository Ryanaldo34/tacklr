package telemetry

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// The spans, attributes and events of a credential's get and refresh.
const (
	OperationGetCredential     = "get_credential"
	OperationRefreshCredential = "refresh_credential"
	AttrCredentialProvider     = "tacklr.credential.provider"
	EventAttrCredential        = "credential.name"
)

// Credentials is creds with a span for each Get (get_credential) and
// Refresh (refresh_credential) in the trace of its ctx: the provider and
// the outcome (ok, expired, error) are the span's, and the credential's
// name and the error go in its log events. No token is ever logged. Nil
// is nil.
func Credentials(creds mount.Credentials) mount.Credentials {
	if creds == nil {
		return nil
	}
	return tracedCredentials{creds}
}

// tracedCredentials is a host's Credentials whose calls are traced.
type tracedCredentials struct {
	creds mount.Credentials
}

// Get is the host's Get, in a get_credential span.
func (t tracedCredentials) Get(ctx context.Context, session, name string) (mount.Credential, error) {
	ctx, span := Tracer().Start(ctx, OperationGetCredential)
	defer span.End()
	c, err := t.creds.Get(ctx, session, name)
	span.SetAttributes(attribute.String(AttrCredentialProvider, c.Provider))
	credentialOutcome(ctx, span, "credential.get_failed", name, err)
	return c, err
}

// Refresh is the host's Refresh, in a refresh_credential span.
func (t tracedCredentials) Refresh(ctx context.Context, session string, stale mount.Credential) (mount.Credential, error) {
	ctx, span := Tracer().Start(ctx, OperationRefreshCredential, trace.WithAttributes(attribute.String(AttrCredentialProvider, stale.Provider)))
	defer span.End()
	c, err := t.creds.Refresh(ctx, session, stale)
	if credentialOutcome(ctx, span, "credential.refresh_failed", stale.Name, err) {
		EmitEvent(ctx, "credential.refreshed", attribute.String(EventAttrCredential, stale.Name))
	}
	return c, err
}

// credentialOutcome sets span's outcome for err, and logs failed with
// name and err when it is not nil. It reports whether err is nil.
func credentialOutcome(ctx context.Context, span trace.Span, failed, name string, err error) bool {
	outcome := OutcomeOK
	switch {
	case errors.Is(err, mount.ErrAuthExpired):
		outcome = OutcomeExpired
	case err != nil:
		outcome = OutcomeError
	}
	span.SetAttributes(attribute.String(AttrOutcome, outcome))
	if err == nil {
		return true
	}
	span.SetStatus(codes.Error, outcome)
	EmitEventSeverity(ctx, failed, log.SeverityWarn, attribute.String(EventAttrCredential, name), attribute.String(EventAttrError, err.Error()))
	return false
}
