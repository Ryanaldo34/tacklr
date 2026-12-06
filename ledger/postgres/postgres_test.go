package postgres_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr/internal/pgtest"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/ledgertest"
	"github.com/ryanaldo34/tacklr/ledger/postgres"
)

// pool is a pool of the shared Postgres, each statement traced as a host's
// pool is (Configure).
func pool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(pgtest.Conn(t))
	if err != nil {
		t.Fatal(err)
	}
	postgres.Configure(cfg)
	p, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func setUp(t *testing.T, p *pgxpool.Pool) *postgres.Store {
	t.Helper()
	s, err := postgres.New(p, postgres.Options{Schema: pgtest.Schema(t)})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Setup(t.Context()); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestStore(t *testing.T) {
	t.Parallel()
	p := pool(t)
	ledgertest.Run(t, func(t *testing.T) ledger.Store { return setUp(t, p) })
}

// TestSetup_deploysThatStartTogetherAllSetUpAndALaterOneKeepsTheData:
// hosts and workers that start at once each run Setup on a new schema, and
// each one succeeds; Setup on a schema that has the tables keeps what they
// hold.
func TestSetup_deploysThatStartTogetherAllSetUpAndALaterOneKeepsTheData(t *testing.T) {
	t.Parallel()
	// Arrange
	s, err := postgres.New(pool(t), postgres.Options{Schema: pgtest.Schema(t)})
	if err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 8)

	// Act
	for range cap(errs) {
		go func() { errs <- s.Setup(t.Context()) }()
	}
	var concurrent []error
	for range cap(errs) {
		concurrent = append(concurrent, <-errs)
	}
	_, createErr := s.Append(t.Context(), ledger.Write{ID: "s", Create: &ledger.Session{Root: "s", Owner: "proc"}})
	again := s.Setup(t.Context())
	_, getErr := s.Session(t.Context(), "s")

	// Assert
	if err := errors.Join(concurrent...); err != nil {
		t.Fatalf("a concurrent setup = %v, want each to succeed", err)
	}
	if createErr != nil || again != nil || getErr != nil {
		t.Fatalf("create %v, setup again %v, session after it %v; want the session kept", createErr, again, getErr)
	}
}
