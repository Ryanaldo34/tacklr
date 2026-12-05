// Package postgres is a ledger.Store in Postgres, and the
// session.SealedStore of the users' sealed tokens beside it. Each method is
// one statement, so an Append is atomic and one round trip.
//
// The host owns the connection pool and passes it in. Every table is
// qualified by the schema, so the pool needs no search_path. Run
// Store.Setup on each deploy.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr/internal/pgtrace"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/session"
)

// DefaultSchema holds the tables when Options.Schema is empty.
const DefaultSchema = "tacklr"

// Options configures New. Zero fields take the defaults.
type Options struct {
	// Schema holds the ledger tables. Default DefaultSchema.
	Schema string
}

// Store is the ledger tables in one schema of the host's pool.
type Store struct {
	pool *pgxpool.Pool
	// schema is the quoted identifier written before every table name.
	schema string
}

var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// New returns the ledger tables of opts.Schema in pool. It does no I/O. It
// fails when the schema is not a plain identifier.
func New(pool *pgxpool.Pool, opts Options) (*Store, error) {
	name := strings.TrimSpace(opts.Schema)
	if name == "" {
		name = DefaultSchema
	}
	if !identifier.MatchString(name) {
		return nil, fmt.Errorf("ledger/postgres: schema %q is not a valid identifier", opts.Schema)
	}
	return &Store{pool: pool, schema: pgx.Identifier{name}.Sanitize()}, nil
}

// Configure sets the tracer of a host's pool config, before
// pgxpool.NewWithConfig: a span for each statement under its caller's
// context, so a turn's trace shows its log's appends and reads. A pool that
// brain/postgres.Configure set up has it already.
func Configure(cfg *pgxpool.Config) {
	cfg.ConnConfig.Tracer = pgtrace.Tracer()
}

func (s *Store) sql(query string) string { return strings.ReplaceAll(query, "{s}", s.schema) }

// Setup creates the schema, the ledger tables and the sealed secrets. Every statement is
// idempotent, and concurrent runs wait for each other on an advisory lock.
func (s *Store) Setup(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx, s.sql(setupScript), pgx.QueryExecModeSimpleProtocol); err != nil {
		return fmt.Errorf("ledger/postgres: setup: %w", err)
	}
	return nil
}

const setupScript = `
SELECT pg_advisory_xact_lock(hashtext('tacklr.ledger_setup:' || '{s}'));
CREATE SCHEMA IF NOT EXISTS {s};

CREATE TABLE IF NOT EXISTS {s}.ledger_sessions (
	id         text PRIMARY KEY,
	root       text NOT NULL,
	parent     text NOT NULL,
	created_at timestamptz NOT NULL,
	tail       bigint NOT NULL DEFAULT 0,
	owner      text NOT NULL
);
CREATE INDEX IF NOT EXISTS ledger_sessions_root ON {s}.ledger_sessions (root);
CREATE INDEX IF NOT EXISTS ledger_sessions_owner ON {s}.ledger_sessions (owner);
CREATE INDEX IF NOT EXISTS ledger_sessions_parent ON {s}.ledger_sessions (parent) WHERE parent <> '';

CREATE TABLE IF NOT EXISTS {s}.ledger_entries (
	session_id text NOT NULL REFERENCES {s}.ledger_sessions (id) ON DELETE CASCADE,
	seq        bigint NOT NULL,
	kind       text NOT NULL,
	value      bytea,
	at         timestamptz NOT NULL,
	PRIMARY KEY (session_id, seq)
);

CREATE TABLE IF NOT EXISTS {s}.ledger_rows (
	session_id text NOT NULL REFERENCES {s}.ledger_sessions (id) ON DELETE CASCADE,
	kind       text NOT NULL,
	key        text NOT NULL,
	seq        bigint NOT NULL,
	hash       bytea,
	PRIMARY KEY (session_id, kind, key, seq)
);

CREATE TABLE IF NOT EXISTS {s}.ledger_values (
	root text NOT NULL,
	hash bytea NOT NULL,
	data bytea NOT NULL,
	PRIMARY KEY (root, hash)
);

CREATE TABLE IF NOT EXISTS {s}.ledger_secrets (
	session_id text PRIMARY KEY,
	sealed     bytea NOT NULL
);
`

func (s *Store) Create(ctx context.Context, sess ledger.Session, entries []ledger.Entry) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, s.sql(`
			INSERT INTO {s}.ledger_sessions (id, root, parent, created_at, owner)
			VALUES ($1, $2, $3, $4, $5)`),
			sess.ID, sess.Root, sess.Parent, sess.Created, sess.Owner)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23505" {
			return session.ErrExists
		}
		if err == nil {
			_, err = s.append(ctx, tx, sess.ID, sess.Owner, entries)
		}
		return err
	})
}

func (s *Store) Session(ctx context.Context, id session.ID) (ledger.Session, error) {
	sess := ledger.Session{ID: id}
	var tail uint64
	err := s.pool.QueryRow(ctx, s.sql(`
		SELECT root, parent, created_at, tail, owner
		FROM {s}.ledger_sessions WHERE id = $1`), id).
		Scan(&sess.Root, &sess.Parent, &sess.Created, &tail, &sess.Owner)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.Session{}, session.ErrNotFound
	}
	if err != nil {
		return ledger.Session{}, err
	}
	sess.Tail = session.Seq(tail)
	return sess, nil
}

func (s *Store) Append(ctx context.Context, id session.ID, owner string, entries []ledger.Entry) (session.Seq, error) {
	return s.append(ctx, s.pool, id, owner, entries)
}

// querier is the pool, or a transaction on it.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// append is Append on q.
func (s *Store) append(ctx context.Context, q querier, id session.ID, owner string, entries []ledger.Entry) (session.Seq, error) {
	kinds := make([]string, len(entries))
	values := make([][]byte, len(entries))
	ats := make([]time.Time, len(entries))
	var rowAt []int64
	var rowKinds, rowKeys []string
	var rowHashes, hashes, data [][]byte
	for i, e := range entries {
		kinds[i], values[i], ats[i] = string(e.Kind), e.Value, e.At
		for _, c := range e.Changes {
			var hash []byte
			if !c.Delete {
				h := ledger.HashOf(c.Value)
				hash = h[:]
				hashes, data = append(hashes, hash), append(data, c.Value)
			}
			rowAt, rowKinds, rowKeys, rowHashes = append(rowAt, int64(i+1)), append(rowKinds, c.Kind), append(rowKeys, c.Key), append(rowHashes, hash)
		}
	}
	var tail *uint64
	var found bool
	err := q.QueryRow(ctx, s.sql(`
		WITH moved AS (
			UPDATE {s}.ledger_sessions SET tail = tail + cardinality($3::text[])
			WHERE id = $1 AND owner = $2
			RETURNING root, tail - cardinality($3::text[]) AS base, tail
		), added AS (
			INSERT INTO {s}.ledger_entries (session_id, seq, kind, value, at)
			SELECT $1, m.base + e.n, e.kind, e.value, e.at
			FROM moved m, unnest($3::text[], $4::bytea[], $5::timestamptz[]) WITH ORDINALITY AS e (kind, value, at, n)
		), rows AS (
			INSERT INTO {s}.ledger_rows (session_id, kind, key, seq, hash)
			SELECT $1, r.kind, r.key, m.base + r.n, r.hash
			FROM moved m, unnest($6::bigint[], $7::text[], $8::text[], $9::bytea[]) AS r (n, kind, key, hash)
		), stored AS (
			INSERT INTO {s}.ledger_values (root, hash, data)
			SELECT m.root, v.hash, v.data
			FROM moved m, unnest($10::bytea[], $11::bytea[]) AS v (hash, data)
			ON CONFLICT DO NOTHING
		)
		SELECT (SELECT tail FROM moved), EXISTS (SELECT 1 FROM {s}.ledger_sessions WHERE id = $1)`),
		id, owner, kinds, values, ats,
		rowAt, rowKinds, rowKeys, rowHashes, hashes, data).Scan(&tail, &found)
	switch {
	case err != nil:
		return 0, err
	case tail != nil:
		return session.Seq(*tail), nil
	case !found:
		return 0, session.ErrNotFound
	}
	return 0, ledger.ErrFenced
}

func (s *Store) Read(ctx context.Context, id session.ID, from, to session.Seq, kinds ...ledger.Kind) ([]ledger.Entry, error) {
	var only []string
	for _, k := range kinds {
		only = append(only, string(k))
	}
	rows, err := s.pool.Query(ctx, s.sql(`
		SELECT e.seq, e.kind, e.value, e.at
		FROM {s}.ledger_sessions s
		LEFT JOIN {s}.ledger_entries e ON e.session_id = s.id AND e.seq BETWEEN $2 AND $3
			AND ($4::text[] IS NULL OR e.kind = ANY($4))
		WHERE s.id = $1 ORDER BY e.seq`),
		id, bigint(uint64(from)), bigint(uint64(to)), only)
	if err != nil {
		return nil, err
	}
	return s.entries(rows)
}

// entries reads the rows of a query that LEFT JOINs a session to its
// entries: no row is an unknown session, and a row without an entry is one
// with none.
func (s *Store) entries(rows pgx.Rows) ([]ledger.Entry, error) {
	var entries []ledger.Entry
	found := false
	var e nullableEntry
	_, err := pgx.ForEachRow(rows, e.targets(), func() error {
		found = true
		if e.seq != nil {
			entries = append(entries, e.entry())
		}
		return nil
	})
	if err == nil && !found {
		err = session.ErrNotFound
	}
	return entries, err
}

func (s *Store) State(ctx context.Context, id session.ID, at session.Seq) ([]ledger.Row, error) {
	rows, err := s.pool.Query(ctx, s.sql(`
		SELECT r.kind, r.key, r.hash IS NOT NULL, v.data
		FROM {s}.ledger_sessions s
		LEFT JOIN LATERAL (
			SELECT DISTINCT ON (kind, key) kind, key, hash FROM {s}.ledger_rows
			WHERE session_id = s.id AND seq <= $2 ORDER BY kind, key, seq DESC
		) r ON true
		LEFT JOIN {s}.ledger_values v ON v.root = s.root AND v.hash = r.hash
		WHERE s.id = $1
		ORDER BY r.kind COLLATE "C", r.key COLLATE "C"`), id, bigint(uint64(at)))
	if err != nil {
		return nil, err
	}
	var out []ledger.Row
	found := false
	var kind, key *string
	var live bool
	var data []byte
	_, err = pgx.ForEachRow(rows, []any{&kind, &key, &live, &data}, func() error {
		found = true
		if live {
			out = append(out, ledger.Row{Kind: *kind, Key: *key, Value: data})
		}
		return nil
	})
	if err == nil && !found {
		err = session.ErrNotFound
	}
	return out, err
}

func (s *Store) Owned(ctx context.Context, addr string) ([]session.ID, error) {
	rows, err := s.pool.Query(ctx, s.sql(`SELECT id FROM {s}.ledger_sessions WHERE owner = $1 ORDER BY id`), addr)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[session.ID])
}

func (s *Store) Children(ctx context.Context, id session.ID) ([]session.ID, error) {
	rows, err := s.pool.Query(ctx, s.sql(`SELECT id FROM {s}.ledger_sessions WHERE parent = $1 ORDER BY id`), id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[session.ID])
}

func (s *Store) Delete(ctx context.Context, root session.ID) error {
	_, err := s.pool.Exec(ctx, s.sql(`
		WITH gone AS (DELETE FROM {s}.ledger_sessions WHERE root = $1)
		DELETE FROM {s}.ledger_values WHERE root = $1`), root)
	return err
}

// PutSealed implements session.SealedStore.
func (s *Store) PutSealed(ctx context.Context, id session.ID, sealed []byte) error {
	_, err := s.pool.Exec(ctx, s.sql(`
		INSERT INTO {s}.ledger_secrets (session_id, sealed) VALUES ($1, $2)
		ON CONFLICT (session_id) DO UPDATE SET sealed = excluded.sealed`), id, sealed)
	return err
}

// GetSealed implements session.SealedStore.
func (s *Store) GetSealed(ctx context.Context, id session.ID) ([]byte, error) {
	var sealed []byte
	err := s.pool.QueryRow(ctx, s.sql(`SELECT sealed FROM {s}.ledger_secrets WHERE session_id = $1`), id).Scan(&sealed)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return sealed, err
}

// DeleteSealed implements session.SealedStore.
func (s *Store) DeleteSealed(ctx context.Context, id session.ID) error {
	_, err := s.pool.Exec(ctx, s.sql(`DELETE FROM {s}.ledger_secrets WHERE session_id = $1`), id)
	return err
}

// nullableEntry scans an entry of an outer join, whose columns are all NULL
// when the session has no entry.
type nullableEntry struct {
	seq   *uint64
	kind  *string
	value []byte
	at    *time.Time
}

func (e *nullableEntry) targets() []any { return []any{&e.seq, &e.kind, &e.value, &e.at} }

func (e *nullableEntry) entry() ledger.Entry {
	return ledger.Entry{Seq: session.Seq(*e.seq), Kind: ledger.Kind(*e.kind), Value: e.value, At: *e.at}
}

// bigint is n as a Postgres bigint; a value past its range is its largest.
func bigint(n uint64) int64 { return int64(min(n, math.MaxInt64)) }
