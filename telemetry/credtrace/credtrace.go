// Package credtrace traces a host's credentials: each Get and Refresh is a
// span of the trace that asked for it. It is apart from package telemetry
// so that a package that traces links no credential type.
package credtrace

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// The spans, attributes and events of a credential's get and refresh.
const (
	operationGet        = "get_credential"
	operationRefresh    = "refresh_credential"
	attrProvider        = "tacklr.credential.provider"
	eventAttrCredential = "credential.name"
)

// Credentials is creds with a span for each Get (get_credential) and
// Refresh (refresh_credential) in the trace of its ctx: the provider and
// the outcome (ok, expired, error) are the span's, and the credential's
// name and the error go in its log events. No token is ever logged. Nil
// is nil.
func Credentials(creds credential.Credentials) credential.Credentials {
	if creds == nil {
		return nil
	}
	return tracedCredentials{creds}
}

// tracedCredentials is a host's Credentials whose calls are traced.
type tracedCredentials struct {
	creds credential.Credentials
}

// Get is the host's Get, in a get_credential span.
func (t tracedCredentials) Get(ctx context.Context, session, name string) (credential.Credential, error) {
	ctx, span := telemetry.Tracer().Start(ctx, operationGet)
	defer span.End()
	c, err := t.creds.Get(ctx, session, name)
	span.SetAttributes(attribute.String(attrProvider, c.Provider))
	credentialOutcome(ctx, span, "credential.get_failed", name, err)
	return c, err
}

// Refresh is the host's Refresh, in a refresh_credential span.
func (t tracedCredentials) Refresh(ctx context.Context, session string, stale credential.Credential) (credential.Credential, error) {
	ctx, span := telemetry.Tracer().Start(ctx, operationRefresh, trace.WithAttributes(attribute.String(attrProvider, stale.Provider)))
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
