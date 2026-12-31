//go:build integration

package postgres_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/ledgertest"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/postgres"
	"github.com/ryanaldo34/tacklr/engine/internal/pgtest"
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
	s := postgres.New(p, postgres.Options{Schema: pgtest.Schema(t)})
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
	s := postgres.New(pool(t), postgres.Options{Schema: pgtest.Schema(t)})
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

// TestStore_failsWithPostgresError: an append Postgres refuses fails with its error,
// and every read and write of a store whose pool is closed fails with the
// pool's error.
func TestStore_failsWithPostgresError(t *testing.T) {
	t.Parallel()
	// Arrange
	p := pool(t)
	s := setUp(t, p)
	ctx := t.Context()
	_, refused := s.Append(ctx, ledger.Write{ID: "\xff", Create: &ledger.Session{Root: "\xff", Owner: "proc"}})
	p.Close()

	// Act
	_, appendOne := s.Append(ctx, ledger.Write{ID: "s"})
	_, appendTwo := s.Append(ctx, ledger.Write{ID: "s"}, ledger.Write{ID: "t"})
	_, sessionErr := s.Session(ctx, "s")
	_, readErr := s.Read(ctx, "s", 1, 2)
	_, stateErr := s.State(ctx, "s", 1)
	_, ownedErr := s.Owned(ctx, "proc")
	_, childrenErr := s.Children(ctx, "s")
	_, unpublishedErr := s.Unpublished(ctx, "proc")
	failed := map[string]error{
		"setup": s.Setup(ctx), "an append": appendOne, "an append to two": appendTwo, "a session": sessionErr,
		"a read": readErr, "a state": stateErr, "owned": ownedErr, "children": childrenErr, "a delete": s.Delete(ctx, "s"),
		"unpublished": unpublishedErr, "a publish": s.Publish(ctx, "s", 1),
	}

	// Assert
	if refused == nil || !strings.Contains(refused.Error(), "SQLSTATE") {
		t.Fatalf("an append of an id that is not UTF-8 = %v; want Postgres's refusal", refused)
	}
	for name, err := range failed {
		if err == nil || !strings.Contains(err.Error(), "closed pool") {
			t.Errorf("%s = %v, want the closed pool's error", name, err)
		}
	}
}
