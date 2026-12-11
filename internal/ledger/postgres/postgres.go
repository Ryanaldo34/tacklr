// Package postgres is a ledger.Store in Postgres. An Append is one
// statement per session it writes, sent in one batch: one round trip for
// one session, and one transaction for several. Each version of a State
// row holds the entry that superseded it, so a State reads only the
// versions live at its entry.
//
// The host owns the connection pool and passes it in. Every table is
// qualified by the schema, so the pool needs no search_path. Run
// Store.Setup on each deploy.
package postgres

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/pgschema"
	"github.com/ryanaldo34/tacklr/internal/pgtrace"
	"github.com/ryanaldo34/tacklr/session"
)

// Options configures New. Zero fields take the defaults.
type Options struct {
	// Schema holds the ledger tables. Default "tacklr".
	Schema string
}

// Store is the ledger tables in one schema of the host's pool.
type Store struct {
	pool *pgxpool.Pool
	// schema is the quoted identifier written before every table name.
	schema string
}

// New returns the ledger tables of opts.Schema in pool. It does no I/O. It
// fails when the schema is not a plain identifier.
func New(pool *pgxpool.Pool, opts Options) (*Store, error) {
	name, err := pgschema.Name(opts.Schema)
	if err != nil {
		return nil, err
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

// Setup creates the schema and the ledger tables. Every statement is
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
	owner      text NOT NULL,
	ended      boolean NOT NULL DEFAULT false,
	published  bigint NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS ledger_sessions_root ON {s}.ledger_sessions (root);
CREATE INDEX IF NOT EXISTS ledger_sessions_owner ON {s}.ledger_sessions (owner) WHERE NOT ended;
CREATE INDEX IF NOT EXISTS ledger_sessions_unpublished ON {s}.ledger_sessions (owner) WHERE published < tail;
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
	until      bigint,
	hash       bytea NOT NULL,
	PRIMARY KEY (session_id, kind, key, seq)
);
CREATE INDEX IF NOT EXISTS ledger_rows_live ON {s}.ledger_rows (session_id, until, kind, key);

CREATE TABLE IF NOT EXISTS {s}.ledger_values (
	root text NOT NULL,
	hash bytea NOT NULL,
	data bytea NOT NULL,
	PRIMARY KEY (root, hash)
);
`

func (s *Store) Session(ctx context.Context, id session.ID) (ledger.Session, error) {
	sess := ledger.Session{ID: id}
	var tail, published uint64
	err := s.pool.QueryRow(ctx, s.sql(`
		SELECT root, parent, created_at, tail, owner, ended, published
		FROM {s}.ledger_sessions WHERE id = $1`), id).
		Scan(&sess.Root, &sess.Parent, &sess.Created, &tail, &sess.Owner, &sess.Ended, &published)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.Session{}, session.ErrNotFound
	}
	if err != nil {
		return ledger.Session{}, err
	}
	sess.Tail, sess.Published = session.Seq(tail), session.Seq(published)
	return sess, nil
}

func (s *Store) Append(ctx context.Context, writes ...ledger.Write) ([]session.Seq, error) {
	tails := make([]session.Seq, len(writes))
	batch := &pgx.Batch{}
	for i, w := range writes {
		batch.Queue(s.sql(appendSQL), appendArgs(w)...).QueryRow(func(row pgx.Row) error {
			var tail *uint64
			switch err := row.Scan(&tail); {
			case err != nil:
				return err
			case tail == nil && w.Create != nil:
				return session.ErrExists
			case tail == nil:
				return session.ErrNotFound
			}
			tails[i] = session.Seq(*tail)
			return nil
		})
	}
	var err error
	if len(writes) == 1 {
		err = s.pool.SendBatch(ctx, batch).Close()
	} else {
		err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error { return tx.SendBatch(ctx, batch).Close() })
	}
	if err != nil {
		return nil, err
	}
	return tails, nil
}

// appendSQL is one write: it creates the session ($2) or moves its tail,
// adds the entries, closes the live version of each row the write changes
// at the entry that changes it first, adds the versions it puts, each live
// until the entry of the write that changes it next, and stores their
// values once per tree. It returns the new tail, or NULL for a session to
// create that is taken or one to add to that is not there.
const appendSQL = `
	WITH created AS (
		INSERT INTO {s}.ledger_sessions (id, root, parent, created_at, owner, tail, ended)
		SELECT $1, $3, $4, $5, $6, cardinality($7::text[]), $19 WHERE $2
		ON CONFLICT DO NOTHING
		RETURNING root, 0::bigint AS base, tail
	), moved AS (
		UPDATE {s}.ledger_sessions SET tail = tail + cardinality($7::text[]), ended = ended OR $19
		WHERE id = $1 AND NOT $2
		RETURNING root, tail - cardinality($7::text[]) AS base, tail
	), m AS (
		SELECT * FROM created UNION ALL SELECT * FROM moved
	), added AS (
		INSERT INTO {s}.ledger_entries (session_id, seq, kind, value, at)
		SELECT $1, m.base + e.n, e.kind, e.value, e.at
		FROM m, unnest($7::text[], $8::bytea[], $9::timestamptz[]) WITH ORDINALITY AS e (kind, value, at, n)
	), superseded AS (
		UPDATE {s}.ledger_rows r SET until = m.base + c.n
		FROM m, unnest($10::bigint[], $11::text[], $12::text[]) AS c (n, kind, key)
		WHERE r.session_id = $1 AND r.until IS NULL AND r.kind = c.kind AND r.key = c.key
	), versions AS (
		INSERT INTO {s}.ledger_rows (session_id, kind, key, seq, until, hash)
		SELECT $1, v.kind, v.key, m.base + v.n, m.base + v.until, v.hash
		FROM m, unnest($13::bigint[], $14::text[], $15::text[], $16::bigint[], $17::bytea[]) AS v (n, kind, key, until, hash)
	), stored AS (
		INSERT INTO {s}.ledger_values (root, hash, data)
		SELECT m.root, v.hash, v.data
		FROM m, unnest($17::bytea[], $18::bytea[]) AS v (hash, data)
		ON CONFLICT DO NOTHING
	)
	SELECT (SELECT tail FROM m)`

// row names one row of a State.
type row struct{ kind, key string }

// appendArgs are the arguments of w's appendSQL: its entries; the rows it
// changes, each at the first entry that does; and the versions it puts,
// each with the entry of the write that changes it next, if any.
func appendArgs(w ledger.Write) []any {
	var rec ledger.Session
	if w.Create != nil {
		rec = *w.Create
	}
	kinds := make([]string, len(w.Entries))
	values := make([][]byte, len(w.Entries))
	ats := make([]time.Time, len(w.Entries))
	var changedAt, putAt []int64
	var changedKinds, changedKeys, putKinds, putKeys []string
	var until []*int64
	var hashes, data [][]byte
	live := map[row]int{}
	changed := map[row]bool{}
	for i, e := range w.Entries {
		kinds[i], values[i], ats[i] = string(e.Kind), e.Value, e.At
		n := int64(i + 1)
		for _, c := range e.Changes {
			r := row{c.Kind, c.Key}
			if v, ok := live[r]; ok {
				until[v] = &n
				delete(live, r)
			} else if !changed[r] {
				changedAt, changedKinds, changedKeys = append(changedAt, n), append(changedKinds, r.kind), append(changedKeys, r.key)
			}
			changed[r] = true
			if !c.Delete {
				h := sha256.Sum256(c.Value)
				live[r] = len(putAt)
				putAt, putKinds, putKeys, until = append(putAt, n), append(putKinds, r.kind), append(putKeys, r.key), append(until, nil)
				hashes, data = append(hashes, h[:]), append(data, c.Value)
			}
		}
	}
	return []any{w.ID, w.Create != nil, rec.Root, rec.Parent, rec.Created, rec.Owner,
		kinds, values, ats, changedAt, changedKinds, changedKeys,
		putAt, putKinds, putKeys, until, hashes, data, w.End}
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
	var out []ledger.Entry
	found := false
	var seq *uint64
	var kind *string
	var value []byte
	var at *time.Time
	_, err = pgx.ForEachRow(rows, []any{&seq, &kind, &value, &at}, func() error {
		found = true
		if seq != nil {
			out = append(out, ledger.Entry{Seq: session.Seq(*seq), Kind: ledger.Kind(*kind), Value: value, At: *at})
		}
		return nil
	})
	if err == nil && !found {
		err = session.ErrNotFound
	}
	return out, err
}

func (s *Store) State(ctx context.Context, id session.ID, at session.Seq, kinds ...string) ([]session.Row, error) {
	rows, err := s.pool.Query(ctx, s.sql(`
		SELECT r.kind, r.key, v.data
		FROM {s}.ledger_sessions s
		LEFT JOIN {s}.ledger_rows r ON r.session_id = s.id AND r.seq <= $2 AND (r.until IS NULL OR r.until > $2)
			AND ($3::text[] IS NULL OR r.kind = ANY($3))
		LEFT JOIN {s}.ledger_values v ON v.root = s.root AND v.hash = r.hash
		WHERE s.id = $1
		ORDER BY r.kind COLLATE "C", r.key COLLATE "C"`), id, bigint(uint64(at)), kinds)
	if err != nil {
		return nil, err
	}
	var out []session.Row
	found := false
	var kind, key *string
	var data []byte
	_, err = pgx.ForEachRow(rows, []any{&kind, &key, &data}, func() error {
		found = true
		if kind != nil {
			out = append(out, session.Row{Kind: *kind, Key: *key, Value: data})
		}
		return nil
	})
	if err == nil && !found {
		err = session.ErrNotFound
	}
	return out, err
}

func (s *Store) Owned(ctx context.Context, addr string) ([]session.ID, error) {
	rows, err := s.pool.Query(ctx, s.sql(`SELECT id FROM {s}.ledger_sessions WHERE owner = $1 AND NOT ended ORDER BY id`), addr)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[session.ID])
}

func (s *Store) Publish(ctx context.Context, id session.ID, through session.Seq) error {
	tag, err := s.pool.Exec(ctx, s.sql(`UPDATE {s}.ledger_sessions SET published = GREATEST(published, $2) WHERE id = $1`), id, bigint(uint64(through)))
	if err == nil && tag.RowsAffected() == 0 {
		err = session.ErrNotFound
	}
	return err
}

func (s *Store) Unpublished(ctx context.Context, addr string) ([]session.ID, error) {
	rows, err := s.pool.Query(ctx, s.sql(`SELECT id FROM {s}.ledger_sessions WHERE owner = $1 AND published < tail ORDER BY id`), addr)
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

// bigint is n as a Postgres bigint; a value past its range is its largest.
func bigint(n uint64) int64 { return int64(min(n, math.MaxInt64)) }
