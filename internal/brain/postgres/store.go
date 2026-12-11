package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// Store is the Postgres brain.Store. Hosts open it with Open and inject it
// into brain.NewEngine. Run Setup before serving; it creates whatever schema
// is missing and is safe to run from many processes at once. It embeds with
// its own Options.Embedding and fuses its search channels with
// Options.Ranking.
type Store struct {
	db        *pgxpool.Pool
	schema    string
	dim       int
	embedding brain.Embedding
	ranking   brain.Ranking
}

// objectSelectCols are the columns scanObject reads, in order.
const objectSelectCols = `
	id, kind, coalesce(title, ''), coalesce(summary, ''), properties,
	coalesce(content, ''), coalesce(content_type, ''), parent_id, position,
	namespace, readers, coalesce(embedding_model, ''), created_at, updated_at, deleted_at
`

// readable is the SQL condition that the objects row alias (with its dot,
// or empty) is one the scope can read, as brain.Scope.CanRead decides. It
// takes the scope's namespace, principals and session id, the args of
// scopeArgs, as $n, $n+1 and $n+2.
func readable(alias string, n int) string {
	return fmt.Sprintf(`%[1]stenant = ($%[2]d::jsonb)->0 AND %[1]snamespace @> $%[2]d::jsonb
		AND (cardinality(%[1]sreaders) = 0 OR %[1]sreaders && $%[3]d::text[])
		AND (NOT %[1]snamespace @> '[{"name": %[5]q}]' OR %[1]snamespace @> jsonb_build_array(jsonb_build_object('name', '%[5]s', 'value', $%[4]d::text)))`,
		alias, n, n+1, n+2, knowledge.SessionTailName)
}

// scopeArgs are the args of readable.
func scopeArgs(scope brain.Scope) []any {
	return []any{scope.Namespace, scope.Principals, scope.SessionID}
}

// Get implements brain.Store.
func (s *Store) Get(ctx context.Context, scope brain.Scope, id uuid.UUID) (brain.Object, error) {
	obj, err := scanObject(s.db.QueryRow(ctx, `SELECT `+objectSelectCols+` FROM objects WHERE id = $1 AND deleted_at IS NULL AND `+readable("", 2),
		append([]any{id}, scopeArgs(scope)...)...))
	if errors.Is(err, brain.ErrNotFound) {
		return brain.Object{}, fmt.Errorf("%w: %s", brain.ErrNotFound, id)
	}
	return obj, err
}

// GetMany implements brain.Store.
func (s *Store) GetMany(ctx context.Context, scope brain.Scope, ids []uuid.UUID) ([]brain.Object, error) {
	found, err := s.queryObjects(ctx, `SELECT `+objectSelectCols+` FROM objects WHERE id = ANY($1) AND deleted_at IS NULL AND `+readable("", 2),
		append([]any{ids}, scopeArgs(scope)...)...)
	if err != nil {
		return nil, fmt.Errorf("postgres: get many: %w", err)
	}
	byID := make(map[uuid.UUID]brain.Object, len(found))
	for _, obj := range found {
		byID[obj.ID] = obj
	}
	out := make([]brain.Object, 0, len(byID))
	for _, id := range ids {
		if o, ok := byID[id]; ok {
			out = append(out, o)
		}
	}
	return out, nil
}

// GetTree implements brain.Store in one query: the object, a part's
// record, and the record's parts q picks, each part with q's total.
func (s *Store) GetTree(ctx context.Context, scope brain.Scope, id uuid.UUID, q brain.PartQuery) (brain.Tree, error) {
	args := append([]any{id, nil}, scopeArgs(scope)...)
	args = append(args, nil, nil, nil)
	if q.Limit > 0 {
		args[1] = q.Limit
	}
	if q.Around > 0 {
		args[5] = q.Around
	}
	if q.After != nil {
		args[6], args[7] = q.After.Position, q.After.ID
	}
	where, fargs := filterSQL(q.Filters, func(column string) string { return column }, len(args)+1)
	rows, _ := s.db.Query(ctx, fmt.Sprintf(treeSQL, where), append(args, fargs...)...)
	defer rows.Close()
	var t brain.Tree
	read := 0
	for rows.Next() {
		var member, total int
		obj, err := scanObject(rows, &member, new(int64), &total)
		if err != nil {
			return brain.Tree{}, err
		}
		switch member {
		case treeObject:
			t.Object = obj
		case treeParent:
			t.Parent = &obj
		default:
			t.Parts, t.Total = append(t.Parts, obj), total
		}
		read++
	}
	if err := rows.Err(); err != nil {
		return brain.Tree{}, fmt.Errorf("postgres: get tree: %w", err)
	}
	if read == 0 {
		return brain.Tree{}, fmt.Errorf("%w: %s", brain.ErrNotFound, id)
	}
	return t, nil
}

// The members of a tree row.
const (
	treeObject = iota
	treeParent
	treePart
)

// treeSQL selects the object, a part's record, and the record's parts that
// pass the filters (%s, from $9), within $6 positions of a part ($6 NULL:
// all), after the key ($7, $8) when set, by key, at most $2 ($2 NULL: all),
// each with how many there are before the limit.
var treeSQL = `
	WITH t AS (
		SELECT id AS tid, parent_id AS tparent, coalesce(position, 0) AS tpos FROM objects
		WHERE id = $1 AND deleted_at IS NULL AND ` + readable("", 3) + `
	), parts AS (
		SELECT ` + objectSelectCols + `, ` + fmt.Sprint(treePart) + `,
		       row_number() OVER (ORDER BY coalesce(position, 0), id) AS rn, count(*) OVER () AS total
		FROM objects JOIN t ON parent_id = coalesce(tparent, tid)
		WHERE deleted_at IS NULL AND ` + readable("", 3) + `
		  AND ($6::int IS NULL OR tparent IS NULL OR abs(coalesce(position, 0) - tpos) <= $6)
		  AND ($7::int IS NULL OR (coalesce(position, 0), id) > ($7, $8::uuid))%s
		ORDER BY rn
		LIMIT $2
	)
	SELECT ` + objectSelectCols + `, ` + fmt.Sprint(treeObject) + ` AS member, 0::bigint AS rn, 0::bigint FROM objects JOIN t ON id = tid
	UNION ALL
	SELECT ` + objectSelectCols + `, ` + fmt.Sprint(treeParent) + `, 0, 0 FROM objects JOIN t ON id = tparent
	WHERE deleted_at IS NULL AND ` + readable("", 3) + `
	UNION ALL
	SELECT * FROM parts
	ORDER BY member, rn`

// Put implements brain.Store: it embeds in.Text, then runs a full-column
// upsert that clears a soft delete and returns the stored row. The conflict
// update only applies to a row visible under scope, so an id held outside
// scope updates nothing (ErrNotFound).
func (s *Store) Put(ctx context.Context, scope brain.Scope, in brain.Indexed) (brain.Object, error) {
	obj, err := s.embedding.Index(ctx, in)
	if err != nil {
		return brain.Object{}, err
	}
	q, args := upsertObject(scope, obj)
	stored, err := scanObject(s.db.QueryRow(ctx, q, args...))
	if errors.Is(err, brain.ErrNotFound) {
		return brain.Object{}, fmt.Errorf("%w: %s", brain.ErrNotFound, obj.ID)
	}
	return stored, err
}

// upsertObject is the statement Put and PutTree run to write obj; it
// returns the stored row. It affects no row when obj.ID is held by a row
// outside scope.
func upsertObject(scope brain.Scope, obj brain.Object) (string, []any) {
	var model *string
	if len(obj.Embedding) > 0 {
		model = &obj.EmbeddingModel
	}
	return `
		INSERT INTO objects (
			id, kind, title, summary, properties, content, content_type,
			parent_id, position, embedding, embedding_model, embedding_updated_at,
			namespace, readers, created_at, updated_at, deleted_at
		) VALUES (
			$1, $2, $3, $4, coalesce($5::jsonb, '{}'), $6, $7,
			$8, $9, $10::real[]::vector, $11, CASE WHEN $11::text IS NULL THEN NULL ELSE $15::timestamptz END,
			$12::jsonb, COALESCE($13::text[], '{}'), $14, $15, NULL
		)
		ON CONFLICT (id) DO UPDATE SET
			kind = EXCLUDED.kind,
			title = EXCLUDED.title,
			summary = EXCLUDED.summary,
			properties = EXCLUDED.properties,
			content = EXCLUDED.content,
			content_type = EXCLUDED.content_type,
			parent_id = EXCLUDED.parent_id,
			position = EXCLUDED.position,
			embedding = EXCLUDED.embedding,
			embedding_model = EXCLUDED.embedding_model,
			embedding_updated_at = EXCLUDED.embedding_updated_at,
			namespace = EXCLUDED.namespace,
			readers = EXCLUDED.readers,
			updated_at = EXCLUDED.updated_at,
			deleted_at = NULL
		WHERE ` + readable("objects.", 16) + `
		RETURNING ` + objectSelectCols, append([]any{
			obj.ID, obj.Kind, obj.Title, obj.Summary, obj.Properties, obj.Content, obj.ContentType,
			obj.ParentID, obj.Position, obj.Embedding, model, obj.Namespace, obj.Readers,
			obj.CreatedAt, obj.UpdatedAt,
		}, scopeArgs(scope)...)
}

// SoftDelete implements brain.Store: id and its parts.
func (s *Store) SoftDelete(ctx context.Context, scope brain.Scope, id uuid.UUID, deletedAt time.Time) error {
	tag, err := s.db.Exec(ctx, `UPDATE objects SET deleted_at = $1, updated_at = $1
		WHERE (id = $2 OR parent_id = $2) AND deleted_at IS NULL AND `+readable("", 3),
		append([]any{deletedAt, id}, scopeArgs(scope)...)...)
	if err != nil {
		return fmt.Errorf("postgres: soft delete: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", brain.ErrNotFound, id)
	}
	return nil
}

// PurgeDeleted implements brain.Store. It also drops parts staged by tree writes
// that never committed.
func (s *Store) PurgeDeleted(ctx context.Context, scope brain.Scope, before time.Time) (int, error) {
	tag, err := s.db.Exec(ctx, fmt.Sprintf(`
		WITH staged AS (DELETE FROM objects_staging WHERE staged_at < $1 AND tenant = ($2::jsonb)->0 AND namespace @> $2::jsonb)
		DELETE FROM objects WHERE (deleted_at < $1 OR (namespace @> '[{"name": %q}]' AND updated_at < $1))
		  AND tenant = ($2::jsonb)->0 AND namespace @> $2::jsonb`, knowledge.SessionTailName), before, scope.Namespace)
	if err != nil {
		return 0, fmt.Errorf("postgres: purge deleted: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// Erase implements brain.Store in one statement.
func (s *Store) Erase(ctx context.Context, scope brain.Scope) ([]uuid.UUID, error) {
	rows, _ := s.db.Query(ctx, `
		WITH gone AS (DELETE FROM objects WHERE tenant = ($1::jsonb)->0 AND namespace @> $1::jsonb RETURNING id, parent_id),
		     staged AS (DELETE FROM objects_staging WHERE tenant = ($1::jsonb)->0 AND namespace @> $1::jsonb)
		SELECT id FROM gone WHERE parent_id IS NULL`, scope.Namespace)
	parents, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return nil, fmt.Errorf("postgres: erase: %w", err)
	}
	return parents, nil
}

// Record is a brain.AuditFunc that appends ev to audit_events.
func (s *Store) Record(ctx context.Context, ev brain.AuditEvent) error {
	if _, err := s.db.Exec(ctx, `
		INSERT INTO audit_events (at, op, namespace, principals, session_id, object_ids, count)
		VALUES ($1, $2, $3::jsonb, COALESCE($4::text[], '{}'), NULLIF($5, ''), COALESCE($6::uuid[], '{}'), $7)`,
		ev.Time, string(ev.Op), ev.Namespace, ev.Principals, ev.SessionID, ev.ObjectIDs, ev.Count,
	); err != nil {
		return fmt.Errorf("postgres: audit: %w", err)
	}
	return nil
}

// PutKind implements brain.Store.
func (s *Store) PutKind(ctx context.Context, k knowledge.KindSpec) error {
	const q = `
		INSERT INTO object_kinds (kind, description, is_parent, is_part, fields)
		VALUES ($1, $2, $3, $4, coalesce($5::jsonb, '[]'))
		ON CONFLICT (kind) DO UPDATE SET
			description = EXCLUDED.description,
			is_parent = EXCLUDED.is_parent,
			is_part = EXCLUDED.is_part,
			fields = EXCLUDED.fields`
	if _, err := s.db.Exec(ctx, q, k.Kind, k.Description, k.IsParent, k.IsPart, k.Fields); err != nil {
		return fmt.Errorf("postgres: put kind: %w", err)
	}
	return nil
}

// ListKinds implements brain.Store.
func (s *Store) ListKinds(ctx context.Context) ([]knowledge.KindSpec, error) {
	rows, _ := s.db.Query(ctx, `SELECT kind, description, is_parent, is_part, fields FROM object_kinds ORDER BY kind`)
	kinds, err := pgx.CollectRows(rows, pgx.RowToStructByPos[knowledge.KindSpec])
	if err != nil {
		return nil, fmt.Errorf("postgres: list kinds: %w", err)
	}
	return kinds, nil
}

// GetByPath implements brain.Store over idx_objects_vfs_path.
func (s *Store) GetByPath(ctx context.Context, scope brain.Scope, path string) (brain.Object, error) {
	obj, err := scanObject(s.db.QueryRow(ctx, `SELECT `+objectSelectCols+` FROM objects
		WHERE properties->>'`+brain.PropVFSPath+`' = $1 AND deleted_at IS NULL AND `+readable("", 2)+` LIMIT 1`,
		append([]any{path}, scopeArgs(scope)...)...))
	if errors.Is(err, brain.ErrNotFound) {
		return brain.Object{}, fmt.Errorf("%w: no object has path %s", brain.ErrNotFound, path)
	}
	return obj, err
}

// queryObjects runs a query that selects objectSelectCols.
func (s *Store) queryObjects(ctx context.Context, q string, args ...any) ([]brain.Object, error) {
	rows, _ := s.db.Query(ctx, q, args...)
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (brain.Object, error) { return scanObject(row) })
}

// scanObject reads one objectSelectCols row, then the columns after them
// into extra. No row is brain.ErrNotFound.
func scanObject(row pgx.Row, extra ...any) (brain.Object, error) {
	var o brain.Object
	err := row.Scan(append([]any{&o.ID, &o.Kind, &o.Title, &o.Summary, &o.Properties, &o.Content, &o.ContentType,
		&o.ParentID, &o.Position, &o.Namespace, &o.Readers, &o.EmbeddingModel, &o.CreatedAt, &o.UpdatedAt, &o.DeletedAt}, extra...)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return brain.Object{}, brain.ErrNotFound
	}
	if err != nil {
		return brain.Object{}, fmt.Errorf("postgres: scan object: %w", err)
	}
	if len(o.Readers) == 0 {
		o.Readers = nil
	}
	return o, nil
}
