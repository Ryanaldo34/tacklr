// Package pgtest runs the Postgres that live tests share: one pgvector
// container per test binary (Ryuk reaps it on exit), with the extensions
// the brain store uses installed in public, and a schema per test.
package pgtest

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

// Image is the Postgres image of the brain store and ledger tests.
const Image = "pgvector/pgvector:0.8.7-pg17"

// schemas counts the schemas Schema named.
var schemas atomic.Int64

// shared is the container the tests share: its connection string and a
// pool on its default schema.
type shared struct {
	conn  string
	admin *pgxpool.Pool
}

// start starts the shared container on first use.
var start = sync.OnceValues(func() (shared, error) {
	ctx := context.Background()
	ctr, err := tcpostgres.Run(ctx, Image,
		tcpostgres.WithDatabase("tacklr"),
		tcpostgres.WithUsername("tacklr"),
		tcpostgres.WithPassword("tacklr"),
		tcpostgres.BasicWaitStrategies(),
		tcpostgres.WithSQLDriver("pgx"),
	)
	if err != nil {
		return shared{}, err
	}
	conn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return shared{}, err
	}
	admin, err := pgxpool.New(ctx, conn)
	if err != nil {
		return shared{}, err
	}
	_, err = admin.Exec(ctx, `
		CREATE EXTENSION IF NOT EXISTS pgcrypto SCHEMA public;
		CREATE EXTENSION IF NOT EXISTS vector SCHEMA public;
		CREATE EXTENSION IF NOT EXISTS pg_trgm SCHEMA public;`)
	return shared{conn: conn, admin: admin}, err
})

// container is the shared container. It fails t if it cannot start.
func container(t testing.TB) shared {
	t.Helper()
	c, err := start()
	if err != nil {
		t.Fatalf("postgres container: %v", err)
	}
	return c
}

// Conn is the container's connection string; it starts the container on
// first use.
func Conn(t testing.TB) string {
	t.Helper()
	return container(t).conn
}

// Admin is a pool on the container's default schema.
func Admin(t testing.TB) *pgxpool.Pool {
	t.Helper()
	return container(t).admin
}

// Schema is a schema name no other test uses; it is dropped when t ends.
func Schema(t testing.TB) string {
	t.Helper()
	admin := container(t).admin
	name := fmt.Sprintf("test_%d", schemas.Add(1))
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+name+" CASCADE"); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	return name
}
