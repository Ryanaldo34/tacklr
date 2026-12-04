// Package stack opens what the example's programs read from the
// environment: telemetry, the Postgres pool with the ledger and the sealed
// credentials on it, the model client, and TLS files.
package stack

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/anthropic"
	ledgerpg "github.com/ryanaldo34/tacklr/ledger/postgres"
	"github.com/ryanaldo34/tacklr/openai"
	"github.com/ryanaldo34/tacklr/session"
	sessionpg "github.com/ryanaldo34/tacklr/session/postgres"
	"github.com/ryanaldo34/tacklr/telemetry/export"
)

// Stack is the runtime's stores on one Postgres pool.
type Stack struct {
	Pool    *pgxpool.Pool
	Ledger  *ledgerpg.Store
	Secrets session.SecretStorage
	// flush sends what telemetry holds and stops it.
	flush func(context.Context) error
}

// Open reads the environment:
//
//	DATABASE_URL  Postgres (required)
//	SEAL_KEY      32 bytes in base64: seals users' tokens (required)
//	OTEL_EXPORTER_OTLP_ENDPOINT, OTEL_EXPORTER_OTLP_PROTOCOL
//	              where traces, metrics and logs go (optional)
//
// service names the program in its telemetry. The program's slog records
// go to stderr and, with the trace and span of their context, to the
// OpenTelemetry logs.
func Open(ctx context.Context, service string) (*Stack, error) {
	flush, err := export.Init(ctx, export.Config{ServiceName: service})
	if err != nil {
		return nil, err
	}
	slog.SetDefault(slog.New(slog.NewMultiHandler(slog.NewTextHandler(os.Stderr, nil), export.SlogHandler())))
	st, err := open(ctx)
	if err != nil {
		_ = flush(ctx)
		return nil, err
	}
	st.flush = flush
	return st, nil
}

func open(ctx context.Context) (*Stack, error) {
	seal, err := base64.StdEncoding.DecodeString(os.Getenv("SEAL_KEY"))
	if err != nil {
		return nil, fmt.Errorf("SEAL_KEY: %w", err)
	}
	sealer, err := session.NewAESGCM(seal)
	if err != nil {
		return nil, fmt.Errorf("SEAL_KEY: %w", err)
	}
	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		return nil, fmt.Errorf("DATABASE_URL: %w", err)
	}
	ledgerpg.Configure(cfg)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("DATABASE_URL: %w", err)
	}
	ledger, err := ledgerpg.New(pool, ledgerpg.Options{})
	if err == nil {
		err = ledger.Setup(ctx)
	}
	var db *sessionpg.DB
	if err == nil {
		db, err = sessionpg.New(pool, sessionpg.Options{})
	}
	if err == nil {
		err = db.Setup(ctx)
	}
	if err != nil {
		pool.Close()
		return nil, err
	}
	return &Stack{Pool: pool, Ledger: ledger, Secrets: db.Secrets(sealer)}, nil
}

// Close releases the pool, and sends what telemetry holds.
func (s *Stack) Close() {
	s.Pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.flush(ctx)
}

// Model is the model the environment names:
//
//	MODEL             the model id (required)
//	ANTHROPIC_API_KEY the key of a Claude model, or
//	OPENAI_API_KEY    the key of an OpenAI-compatible model (one is required)
//	ANTHROPIC_BASE_URL, OPENAI_BASE_URL
//	                  the model's endpoint (optional)
func Model() (tacklr.Model, error) {
	id := os.Getenv("MODEL")
	httpClient := &http.Client{Timeout: 5 * time.Minute}
	switch {
	case id == "":
		return nil, errors.New("MODEL must be set")
	case os.Getenv("ANTHROPIC_API_KEY") != "":
		m := anthropic.New(httpClient).WithApiKey(os.Getenv("ANTHROPIC_API_KEY")).WithModel(id)
		if url := os.Getenv("ANTHROPIC_BASE_URL"); url != "" {
			m = m.WithURL(url)
		}
		return m, nil
	case os.Getenv("OPENAI_API_KEY") != "":
		m := openai.New(httpClient).WithApiKey(os.Getenv("OPENAI_API_KEY")).WithModel(id)
		if url := os.Getenv("OPENAI_BASE_URL"); url != "" {
			m = m.WithURL(url)
		}
		return m, nil
	}
	return nil, errors.New("ANTHROPIC_API_KEY or OPENAI_API_KEY must be set")
}

// LoadTLS reads a certificate and its key from the PEM files certFile and
// keyFile, and the roots in the PEM file caFile.
func LoadTLS(certFile, keyFile, caFile string) (tls.Certificate, *x509.CertPool, error) {
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("load the certificate %q: %w", certFile, err)
	}
	pem, err := os.ReadFile(caFile) //nolint:gosec // G304: the path is the operator's setting
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("read the roots %q: %w", caFile, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return tls.Certificate{}, nil, fmt.Errorf("the roots %q have no PEM certificates", caFile)
	}
	return certificate, roots, nil
}
