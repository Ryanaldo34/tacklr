package postgres_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr/internal/pgtest"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/ledgertest"
	"github.com/ryanaldo34/tacklr/ledger/postgres"
	"github.com/ryanaldo34/tacklr/session"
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
	_, createErr := s.Append(t.Context(), ledger.Write{Session: ledger.Session{ID: "s", Root: "s", Owner: "proc"}, Create: true})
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

// TestNew_refusesASchemaThatIsNotAnIdentifier: a schema name that would
// need quoting is refused before any I/O; an empty one is the default.
func TestNew_refusesASchemaThatIsNotAnIdentifier(t *testing.T) {
	t.Parallel()

	_, bad := postgres.New(nil, postgres.Options{Schema: "a; DROP TABLE x"})
	_, empty := postgres.New(nil, postgres.Options{})

	if bad == nil || empty != nil {
		t.Fatalf("bad schema %v, default schema %v; want an error, then none", bad, empty)
	}
}

// TestStore_failsEveryCallWhenTheDatabaseIsGone: with the pool closed, each
// method returns the database's error, not a ledger outcome.
func TestStore_failsEveryCallWhenTheDatabaseIsGone(t *testing.T) {
	t.Parallel()
	p := pool(t)
	s := setUp(t, p)
	ctx := t.Context()
	p.Close()

	_, sessionErr := s.Session(ctx, "s")
	_, readErr := s.Read(ctx, "s", 1, 9)
	_, stateErr := s.State(ctx, "s", 1)
	_, appendErr := s.Append(ctx, ledger.Write{Session: ledger.Session{ID: "s"}})
	_, createErr := s.Append(ctx, ledger.Write{Session: ledger.Session{ID: "s", Root: "s"}, Create: true})
	_, ownedErr := s.Owned(ctx, "proc")
	_, childrenErr := s.Children(ctx, "s")
	errs := map[string]error{
		"setup":    s.Setup(ctx),
		"create":   createErr,
		"session":  sessionErr,
		"append":   appendErr,
		"read":     readErr,
		"owned":    ownedErr,
		"children": childrenErr,
		"delete":   s.Delete(ctx, "s"),
		"state":    stateErr,
	}

	for name, err := range errs {
		if err == nil || errors.Is(err, session.ErrNotFound) {
			t.Errorf("%s on a closed pool %v; want the database's error", name, err)
		}
	}
}
