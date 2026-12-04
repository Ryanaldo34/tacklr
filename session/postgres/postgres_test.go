package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr/internal/pgtest"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/session/postgres"
	"github.com/ryanaldo34/tacklr/session/storetest"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// testDB is the session tables, set up in a schema of their own, over a
// pool of the shared container.
func testDB(t *testing.T) (*postgres.DB, *pgxpool.Pool, string) {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), pgtest.Conn(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	schema := pgtest.Schema(t)
	db, err := postgres.New(pool, postgres.Options{Schema: schema})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Setup(t.Context()); err != nil {
		t.Fatal(err)
	}
	return db, pool, schema
}

func sealer(t *testing.T) *session.AESGCM {
	t.Helper()
	s, err := session.NewAESGCM(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestSetup_deploysThatStartTogetherAllSetUp: hosts and workers that start
// at once each run Setup on a new schema, and each one succeeds.
func TestSetup_deploysThatStartTogetherAllSetUp(t *testing.T) {
	t.Parallel()
	// Arrange
	pool, err := pgxpool.New(t.Context(), pgtest.Conn(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	db, err := postgres.New(pool, postgres.Options{Schema: pgtest.Schema(t)})
	if err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 8)

	// Act
	for range cap(errs) {
		go func() { errs <- db.Setup(t.Context()) }()
	}

	// Assert
	for range cap(errs) {
		if err := <-errs; err != nil {
			t.Fatalf("a concurrent setup = %v, want each to succeed", err)
		}
	}
}

// TestPostgresSecrets_meetTheContract: the Postgres SecretStorage meets the
// contract every SecretStorage must meet.
func TestPostgresSecrets_meetTheContract(t *testing.T) {
	t.Parallel()
	storetest.Secrets(t, func(t *testing.T) session.SecretStorage {
		db, _, _ := testDB(t)
		return db.Secrets(sealer(t))
	})
}

// TestSecrets_sealATokenToItsSession: a user's token is sealed to its
// session. The row opens for that session only. A row of another session
// and a row that opens to what is not a bag fail the call, and the owner
// gets its token back.
func TestSecrets_sealATokenToItsSession(t *testing.T) {
	t.Parallel()
	// Arrange
	db, pool, schema := testDB(t)
	aes := sealer(t)
	secrets := db.Secrets(aes)
	ctx := t.Context()
	bag := session.Secrets{Auth: session.AuthContext{Bindings: []mount.Binding{{
		Provider: mount.ProviderGoogleDrive, Auth: mount.Credential{Token: "user-refresh-token"},
	}}}}
	if err := secrets.Put(ctx, "alice", bag); err != nil {
		t.Fatal(err)
	}
	var sealed []byte
	table := schema + ".session_secrets"
	if err := pool.QueryRow(ctx, `SELECT sealed FROM `+table+` WHERE session_id = 'alice'`).Scan(&sealed); err != nil {
		t.Fatal(err)
	}
	garbled, _ := aes.Seal(ctx, []byte("not json"), []byte("bob"))
	if _, err := pool.Exec(ctx, `INSERT INTO `+table+` (session_id, sealed) VALUES ('mallory', $1), ('bob', $2)`, sealed, garbled); err != nil {
		t.Fatal(err)
	}

	// Act
	opened, openErr := aes.Open(ctx, sealed, []byte("alice"))
	_, swapped := secrets.Get(ctx, "mallory")
	_, decodeErr := secrets.Get(ctx, "bob")
	own, ownErr := secrets.Get(ctx, "alice")

	// Assert
	if openErr != nil || !bytes.Contains(opened, []byte("user-refresh-token")) {
		t.Fatalf("the row opened for its session = %q, %v; want the sealed bag", opened, openErr)
	}
	if swapped == nil || decodeErr == nil || ownErr != nil || own.Auth.Bindings[0].Auth.Token != "user-refresh-token" {
		t.Fatalf("another session's row %v, a row that is not a bag %v, own %+v %v; want both refused and the owner's token back", swapped, decodeErr, own, ownErr)
	}
}

// refusingSealer is a host's key service that is down: it seals and opens
// nothing.
type refusingSealer struct{}

func (refusingSealer) Seal(context.Context, []byte, []byte) ([]byte, error) {
	return nil, errors.New("key service unavailable")
}

func (refusingSealer) Open(context.Context, []byte, []byte) ([]byte, error) {
	return nil, errors.New("key service unavailable")
}

// TestSecrets_failAPutTheKeyServiceCannotSeal: a bag the host's key service
// does not seal is not stored, and the put fails with the service's error.
func TestSecrets_failAPutTheKeyServiceCannotSeal(t *testing.T) {
	t.Parallel()
	// Arrange
	db, _, _ := testDB(t)
	secrets := db.Secrets(refusingSealer{})
	bag := session.Secrets{Auth: session.AuthContext{Bindings: []mount.Binding{{
		Provider: mount.ProviderGoogleDrive, Auth: mount.Credential{Token: "user-refresh-token"},
	}}}}

	// Act
	err := secrets.Put(t.Context(), "alice", bag)
	_, getErr := secrets.Get(t.Context(), "alice")

	// Assert
	if err == nil || !strings.Contains(err.Error(), "key service unavailable") || getErr != nil {
		t.Fatalf("put %v, then get %v; want the seal's error and nothing stored", err, getErr)
	}
}

// TestSecrets_failEveryCallOnAClosedPool: every call fails cleanly when the
// database is gone. A schema that is not an identifier is refused.
func TestSecrets_failEveryCallOnAClosedPool(t *testing.T) {
	t.Parallel()
	db, pool, _ := testDB(t)
	_, badSchema := postgres.New(pool, postgres.Options{Schema: "x;drop"})
	pool.Close()
	ctx := t.Context()
	secrets := db.Secrets(sealer(t))
	bag := session.Secrets{Auth: session.AuthContext{Bindings: []mount.Binding{{Provider: "gdrive", Auth: mount.Credential{Token: "t"}}}}}
	_, getErr := secrets.Get(ctx, "s")
	errs := map[string]error{
		"setup": db.Setup(ctx), "put secrets": secrets.Put(ctx, "s", bag), "get secrets": getErr,
		"delete secrets": secrets.Delete(ctx, "s"),
	}

	if _, err := postgres.New(pool, postgres.Options{}); badSchema == nil || err != nil {
		t.Errorf("schema not an identifier %v, default schema %v; want the first refused", badSchema, err)
	}
	for name, err := range errs {
		if err == nil {
			t.Errorf("%s on a closed pool succeeded", name)
		}
	}
}
