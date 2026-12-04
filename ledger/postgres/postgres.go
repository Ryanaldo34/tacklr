// Package postgres is a ledger.Store in Postgres, and the
// session.SealedStore of the users' sealed tokens beside it. Each method is
// one statement, so an Append is atomic and one round trip; a second
// statement runs only to tell apart why a write changed nothing.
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
	specialist text NOT NULL,
	worker     text NOT NULL,
	task       boolean NOT NULL,
	mounts     jsonb,
	agent      bytea NOT NULL,
	created_at timestamptz NOT NULL,
	tail       bigint NOT NULL DEFAULT 0,
	owner      text NOT NULL DEFAULT '',
	token      bigint NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS ledger_sessions_root ON {s}.ledger_sessions (root);
CREATE INDEX IF NOT EXISTS ledger_sessions_owner ON {s}.ledger_sessions (owner) WHERE owner <> '';
CREATE INDEX IF NOT EXISTS ledger_sessions_parent ON {s}.ledger_sessions (parent) WHERE parent <> '';

CREATE TABLE IF NOT EXISTS {s}.ledger_entries (
	session_id text NOT NULL REFERENCES {s}.ledger_sessions (id) ON DELETE CASCADE,
	seq        bigint NOT NULL,
	kind       text NOT NULL,
	value      bytea,
	agent      bytea NOT NULL,
	at         timestamptz NOT NULL,
	PRIMARY KEY (session_id, seq)
);
CREATE INDEX IF NOT EXISTS ledger_entries_kind ON {s}.ledger_entries (session_id, kind, seq);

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
			INSERT INTO {s}.ledger_sessions (id, root, parent, specialist, worker, task, mounts, agent, created_at, owner, token)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 1)`),
			sess.ID, sess.Root, sess.Parent, sess.Specialist, sess.Worker, sess.Task, sess.Mounts, sess.Agent[:], sess.Created, sess.Owner.Addr)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23505" {
			return session.ErrExists
		}
		if err == nil {
			err = s.append(ctx, tx, sess.ID, 1, 0, entries)
		}
		return err
	})
}

func (s *Store) Session(ctx context.Context, id session.ID) (ledger.Session, error) {
	sess := ledger.Session{ID: id}
	var agent []byte
	var tail, token uint64
	err := s.pool.QueryRow(ctx, s.sql(`
		SELECT root, parent, specialist, worker, task, mounts, agent, created_at, tail, owner, token
		FROM {s}.ledger_sessions WHERE id = $1`), id).
		Scan(&sess.Root, &sess.Parent, &sess.Specialist, &sess.Worker, &sess.Task, &sess.Mounts, &agent, &sess.Created, &tail, &sess.Owner.Addr, &token)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.Session{}, session.ErrNotFound
	}
	if err != nil {
		return ledger.Session{}, err
	}
	sess.Agent = ledger.Hash(agent)
	sess.Tail, sess.Owner.Token = session.Seq(tail), ledger.Token(token)
	return sess, nil
}

func (s *Store) Append(ctx context.Context, id session.ID, tok ledger.Token, tail session.Seq, entries []ledger.Entry) error {
	return s.append(ctx, s.pool, id, tok, tail, entries)
}

// querier is the pool, or a transaction on it.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// append is Append on q.
func (s *Store) append(ctx context.Context, q querier, id session.ID, tok ledger.Token, tail session.Seq, entries []ledger.Entry) error {
	kinds := make([]string, len(entries))
	values := make([][]byte, len(entries))
	agents := make([][]byte, len(entries))
	ats := make([]time.Time, len(entries))
	var rowAt []int64
	var rowKinds, rowKeys []string
	var rowHashes, hashes, data [][]byte
	for i, e := range entries {
		kinds[i], values[i], agents[i], ats[i] = string(e.Kind), e.Value, e.Agent[:], e.At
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
	var moved bool
	var token *uint64
	err := q.QueryRow(ctx, s.sql(`
		WITH moved AS (
			UPDATE {s}.ledger_sessions SET tail = tail + cardinality($4::text[])
			WHERE id = $1 AND token = $2 AND tail = $3
			RETURNING root
		), added AS (
			INSERT INTO {s}.ledger_entries (session_id, seq, kind, value, agent, at)
			SELECT $1, $3 + e.n, e.kind, e.value, e.agent, e.at
			FROM unnest($4::text[], $5::bytea[], $6::bytea[], $7::timestamptz[]) WITH ORDINALITY AS e (kind, value, agent, at, n)
			WHERE EXISTS (SELECT 1 FROM moved)
		), rows AS (
			INSERT INTO {s}.ledger_rows (session_id, kind, key, seq, hash)
			SELECT $1, r.kind, r.key, $3 + r.n, r.hash
			FROM unnest($8::bigint[], $9::text[], $10::text[], $11::bytea[]) AS r (n, kind, key, hash)
			WHERE EXISTS (SELECT 1 FROM moved)
		), stored AS (
			INSERT INTO {s}.ledger_values (root, hash, data)
			SELECT (SELECT root FROM moved), v.hash, v.data
			FROM unnest($12::bytea[], $13::bytea[]) AS v (hash, data)
			WHERE EXISTS (SELECT 1 FROM moved)
			ON CONFLICT DO NOTHING
		)
		SELECT EXISTS (SELECT 1 FROM moved), (SELECT token FROM {s}.ledger_sessions WHERE id = $1)`),
		id, bigint(uint64(tok)), bigint(uint64(tail)), kinds, values, agents, ats,
		rowAt, rowKinds, rowKeys, rowHashes, hashes, data).Scan(&moved, &token)
	switch {
	case err != nil || moved:
		return err
	case token == nil:
		return session.ErrNotFound
	case ledger.Token(*token) != tok:
		return ledger.ErrFenced
	}
	return ledger.ErrConflict
}

func (s *Store) Read(ctx context.Context, id session.ID, from, to session.Seq, kinds ...ledger.Kind) ([]ledger.Entry, error) {
	var only []string
	for _, k := range kinds {
		only = append(only, string(k))
	}
	rows, err := s.pool.Query(ctx, s.sql(`
		SELECT e.seq, e.kind, e.value, e.agent, e.at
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

func (s *Store) Last(ctx context.Context, id session.ID, kind ledger.Kind) (ledger.Entry, error) {
	var e nullableEntry
	err := s.pool.QueryRow(ctx, s.sql(`
		SELECT e.seq, e.kind, e.value, e.agent, e.at
		FROM {s}.ledger_sessions s
		LEFT JOIN LATERAL (
			SELECT * FROM {s}.ledger_entries WHERE session_id = s.id AND kind = $2 ORDER BY seq DESC LIMIT 1
		) e ON true
		WHERE s.id = $1`), id, kind).Scan(e.targets()...)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.Entry{}, session.ErrNotFound
	}
	if err != nil || e.seq == nil {
		return ledger.Entry{}, err
	}
	return e.entry(), nil
}

func (s *Store) From(ctx context.Context, id session.ID, kind ledger.Kind) ([]ledger.Entry, error) {
	rows, err := s.pool.Query(ctx, s.sql(`
		SELECT e.seq, e.kind, e.value, e.agent, e.at
		FROM {s}.ledger_sessions s
		LEFT JOIN {s}.ledger_entries e ON e.session_id = s.id AND e.seq >= coalesce(
			(SELECT max(seq) FROM {s}.ledger_entries WHERE session_id = s.id AND kind = $2), 1)
		WHERE s.id = $1 ORDER BY e.seq`), id, kind)
	if err != nil {
		return nil, err
	}
	return s.entries(rows)
}

func (s *Store) Checkpoint(ctx context.Context, id session.ID, at session.Seq) ([]session.CheckpointEntry, error) {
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
	var out []session.CheckpointEntry
	found := false
	var kind, key *string
	var live bool
	var data []byte
	_, err = pgx.ForEachRow(rows, []any{&kind, &key, &live, &data}, func() error {
		found = true
		if live {
			out = append(out, session.CheckpointEntry{Kind: *kind, Key: *key, Value: data})
		}
		return nil
	})
	if err == nil && !found {
		err = session.ErrNotFound
	}
	return out, err
}

func (s *Store) Acquire(ctx context.Context, id session.ID, addr string, expect ledger.Token) (ledger.Token, error) {
	var token *uint64
	var found bool
	err := s.pool.QueryRow(ctx, s.sql(`
		WITH acquired AS (
			UPDATE {s}.ledger_sessions SET owner = $2, token = token + 1
			WHERE id = $1 AND token = $3 RETURNING token
		)
		SELECT (SELECT token FROM acquired), EXISTS (SELECT 1 FROM {s}.ledger_sessions WHERE id = $1)`),
		id, addr, bigint(uint64(expect))).Scan(&token, &found)
	switch {
	case err != nil:
		return 0, err
	case !found:
		return 0, session.ErrNotFound
	case token == nil:
		return 0, ledger.ErrFenced
	}
	return ledger.Token(*token), nil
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
	seq          *uint64
	kind         *string
	value, agent []byte
	at           *time.Time
}

func (e *nullableEntry) targets() []any { return []any{&e.seq, &e.kind, &e.value, &e.agent, &e.at} }

func (e *nullableEntry) entry() ledger.Entry {
	return ledger.Entry{Seq: session.Seq(*e.seq), Kind: ledger.Kind(*e.kind), Value: e.value, Agent: ledger.Hash(e.agent), At: *e.at}
}

// bigint is n as a Postgres bigint; a value past its range is its largest.
func bigint(n uint64) int64 { return int64(min(n, math.MaxInt64)) }
