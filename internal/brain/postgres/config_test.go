package postgres_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/ryanaldo34/tacklr/internal/brain/postgres"
)

// TestConfigureAndOpen_rejectABadSchema: Configure and Open reject a schema
// name that is not a plain identifier, and Configure puts the default schema
// on the search path when the schema is empty.
func TestConfigureAndOpen_rejectABadSchema(t *testing.T) {
	t.Parallel()
	cfg, err := pgxpool.ParseConfig("postgres://u:p@db.example.com:5432/postgres")
	if err != nil {
		t.Fatal(err)
	}
	bad := postgres.Options{Schema: "public;drop"}
	configureErr := postgres.Configure(cfg, bad)
	_, openErr := postgres.Open(nil, bad)
	defaultErr := postgres.Configure(cfg, postgres.Options{})

	if configureErr == nil || openErr == nil {
		t.Fatalf("configure = %v, open = %v, want both to reject the schema", configureErr, openErr)
	}
	if path := cfg.ConnConfig.RuntimeParams["search_path"]; defaultErr != nil || path != postgres.DefaultSchema+", public" {
		t.Fatalf("configure with no schema = %v, search path %q, want the default schema first", defaultErr, path)
	}
}
