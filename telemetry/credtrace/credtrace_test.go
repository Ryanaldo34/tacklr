package credtrace_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	lognoop "go.opentelemetry.io/otel/log/noop"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/telemetry/credtrace"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// events is an in-memory log exporter: it keeps each event's name and
// severity.
type events struct {
	mu   sync.Mutex
	seen []string
}

func (e *events) Export(_ context.Context, records []sdklog.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, r := range records {
		e.seen = append(e.seen, r.EventName()+"/"+r.Severity().String())
	}
	return nil
}

func (e *events) Shutdown(context.Context) error   { return nil }
func (e *events) ForceFlush(context.Context) error { return nil }

// brokenStore is a host's Credentials whose store cannot be reached.
type brokenStore struct{}

func (brokenStore) Get(context.Context, string, string) (credential.Credential, error) {
	return credential.Credential{}, errors.New("the store is down")
}

func (brokenStore) Refresh(context.Context, string, credential.Credential) (credential.Credential, error) {
	return credential.Credential{}, errors.New("the store is down")
}

// TestCredentials_spansEachGetAndRefreshWithItsOutcome: each get and
// refresh of the host's credentials is a span with the provider and the
// outcome, and a failure, or a refresh, is a log event; none means none.
func TestCredentials_spansEachGetAndRefreshWithItsOutcome(t *testing.T) {
	spans, logged := tracetest.NewSpanRecorder(), &events{}
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetLoggerProvider(sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(logged))))
	t.Cleanup(func() {
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		otel.SetLoggerProvider(lognoop.NewLoggerProvider())
	})
	drive := credential.Credential{Name: "drive", Provider: mount.ProviderGoogleDrive, Token: "old"}
	host := testcreds.New(drive)
	host.Renews(credential.Credential{Name: "drive", Provider: mount.ProviderGoogleDrive, Token: "new"})
	creds, broken := credtrace.Credentials(host), credtrace.Credentials(brokenStore{})

	_, getErr := creds.Get(t.Context(), "s", "drive")
	refreshed, refreshErr := creds.Refresh(t.Context(), "s", drive)
	_, lapsedErr := creds.Refresh(t.Context(), "s", refreshed)
	_, brokenErr := broken.Get(t.Context(), "s", "drive")

	if getErr != nil || refreshErr != nil || !errors.Is(lapsedErr, credential.ErrExpired) || brokenErr == nil || credtrace.Credentials(nil) != nil {
		t.Fatalf("get %v, refresh %v, lapsed %v, broken %v; want the host's outcomes", getErr, refreshErr, lapsedErr, brokenErr)
	}
	var got []string
	for _, s := range spans.Ended() {
		attrs := attribute.NewSet(s.Attributes()...)
		provider, _ := attrs.Value("tacklr.credential.provider")
		outcome, _ := attrs.Value("tacklr.outcome")
		got = append(got, s.Name()+"/"+provider.AsString()+"/"+outcome.AsString())
	}
	want := []string{"get_credential/gdrive/ok", "refresh_credential/gdrive/ok", "refresh_credential/gdrive/expired", "get_credential//error"}
	if !slices.Equal(got, want) || !slices.Equal(logged.seen, []string{"credential.refreshed/INFO", "credential.refresh_failed/WARN", "credential.get_failed/WARN"}) {
		t.Errorf("spans %v, events %v; want %v and the refresh, then the failures", got, logged.seen, want)
	}
}
