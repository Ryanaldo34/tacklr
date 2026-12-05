package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/ryanaldo34/tacklr/brain"
)

// Search implements brain.Store in one round trip: every channel is one
// query of a batch over the scope's records and parts, and the store fuses
// the lists with its Ranking. Filters test the record a row belongs to: a
// part is joined to its parent only when there are filters.
// Search ranks by the words (full text; rows that hold every term first)
// and by meaning (the query's embedding, same model only; a query that does
// not embed is answered by its words). Exact search ranks by the words and
// by trigram similarity, and puts an exact title match first. An empty
// query lists the records the filters match, newest first, in one indexed
// query.
func (s *Store) Search(ctx context.Context, scope brain.Scope, q brain.RecordSearch) ([]brain.ScoredID, error) {
	plan := q.Filters
	query := strings.TrimSpace(q.Query)
	if query == "" {
		return s.listRecords(ctx, scope, plan, q.IDs, q.Limit)
	}
	join := ""
	if len(plan) > 0 {
		join = " LEFT JOIN objects par ON par.id = o.parent_id"
	}
	b := &pgx.Batch{}
	channel := func(sql string, input any, extra ...any) {
		args := append(append([]any{input, q.Limit}, scopeArgs(scope)...), extra...)
		where, fargs := restrict(plan, q, len(args)+1)
		b.Queue(fmt.Sprintf(sql, join, where), append(args, fargs...)...)
	}
	channel(partLexicalSQL, query)
	if q.Exact {
		channel(partTrigramSQL, query)
	} else if vec, err := s.embedding.EmbedOne(ctx, query); err != nil {
		slog.WarnContext(ctx, "query embed failed; searching text only", "error", err)
	} else if vec != nil {
		channel(partVectorSQL, vec, s.embedding.Model())
	}
	br := s.db.SendBatch(ctx, b)
	defer br.Close()
	lists := make([][]brain.ScoredID, b.Len())
	for i := range lists {
		rows, _ := br.Query()
		var err error
		if lists[i], err = pgx.CollectRows(rows, scanHit); err != nil {
			return nil, fmt.Errorf("postgres: search: %w", err)
		}
	}
	fused := s.ranking.Fuse(q.Now, lists...)
	if q.Exact {
		fused = brain.TitleFirst(fused, query)
	}
	return fused[:min(len(fused), q.Limit)], nil
}

// restrict is the WHERE suffix and arguments, from $start, of the filters
// and, when q sets them, of keeping only Within's parts or the rows of IDs'
// records.
func restrict(plan brain.FilterPlan, q brain.RecordSearch, start int) (string, []any) {
	where, args := filterSQL(plan, recordColumn, start)
	if q.Within != uuid.Nil {
		where += fmt.Sprintf(" AND o.parent_id = $%d", start+len(args))
		args = append(args, q.Within)
	}
	if len(q.IDs) > 0 {
		where += fmt.Sprintf(" AND coalesce(o.parent_id, o.id) = ANY($%d::uuid[])", start+len(args))
		args = append(args, q.IDs)
	}
	return where, args
}

// listRecords is the records under scope that plan matches (among ids
// when set), newest first.
func (s *Store) listRecords(ctx context.Context, scope brain.Scope, plan brain.FilterPlan, ids []uuid.UUID, limit int) ([]brain.ScoredID, error) {
	where, args := filterSQL(plan, func(column string) string { return "o." + column }, 5)
	if len(ids) > 0 {
		where += fmt.Sprintf(" AND o.id = ANY($%d::uuid[])", 5+len(args))
		args = append(args, ids)
	}
	rows, _ := s.db.Query(ctx, fmt.Sprintf(listRecordsSQL, where), append(append([]any{limit}, scopeArgs(scope)...), args...)...)
	hits, err := pgx.CollectRows(rows, scanHit)
	if err != nil {
		return nil, fmt.Errorf("postgres: list records: %w", err)
	}
	return hits, nil
}

// listRecordsSQL takes the filters (%s); idx_objects_records_recent serves
// its order.
var listRecordsSQL = `
	SELECT o.id, coalesce(o.title, ''), coalesce(o.content, ''), o.parent_id, o.position, o.updated_at, 0::float8
	FROM objects o
	WHERE o.deleted_at IS NULL AND o.parent_id IS NULL AND ` + readable("o.", 2) + `%s
	ORDER BY o.updated_at DESC, o.id
	LIMIT $1`

// recordColumn is column of the record a searched row belongs to: its
// parent's when the row is a part (the join is in place whenever a filter
// uses it), else its own.
func recordColumn(column string) string {
	return "coalesce(par." + column + ", o." + column + ")"
}

// Every channel selects the columns scanHit reads. It takes its input as $1,
// the limit as $2 and the scope as $3 to $5, the parent join (%[1]s) and the
// filters (%[2]s).
var (
	// ts_rank_cd with normalization 32 (rank / (rank + 1)) is below 1, so
	// adding 1 when every term matches ranks those rows first.
	partLexicalSQL = `
		SELECT o.id, coalesce(o.title, ''), coalesce(o.content, ''), o.parent_id, o.position, o.updated_at,
		       ts_rank_cd(o.search_tsv, tacklr_web_terms($1, false), 32)
		         + (o.search_tsv @@ tacklr_web_terms($1, true))::int AS score
		FROM objects o%[1]s
		WHERE o.deleted_at IS NULL
		  AND o.search_tsv @@ tacklr_web_terms($1, false)
		  AND ` + readable("o.", 3) + `%[2]s
		ORDER BY score DESC
		LIMIT $2`
	partTrigramSQL = `
		SELECT o.id, coalesce(o.title, ''), coalesce(o.content, ''), o.parent_id, o.position, o.updated_at,
		       GREATEST(similarity(coalesce(o.title, ''), $1), word_similarity($1, coalesce(o.content, ''))) AS score
		FROM objects o%[1]s
		WHERE o.deleted_at IS NULL
		  AND (strpos(lower(coalesce(o.title, '')), lower($1)) > 0
		    OR strpos(lower(coalesce(o.content, '')), lower($1)) > 0
		    OR similarity(coalesce(o.title, ''), $1) > 0.3
		    OR word_similarity($1, coalesce(o.content, '')) > 0.3)
		  AND ` + readable("o.", 3) + `%[2]s
		ORDER BY score DESC
		LIMIT $2`
	// A cosine distance of 1 or more is no likeness at all, so it is no hit.
	// The model is $6.
	partVectorSQL = `
		SELECT o.id, coalesce(o.title, ''), coalesce(o.content, ''), o.parent_id, o.position, o.updated_at,
		       1 - (o.embedding <=> $1::real[]::vector) AS score
		FROM objects o%[1]s
		WHERE o.deleted_at IS NULL
		  AND o.embedding_model = $6 AND o.embedding <=> $1::real[]::vector < 1
		  AND ` + readable("o.", 3) + `%[2]s
		ORDER BY o.embedding <=> $1::real[]::vector
		LIMIT $2`
)

func scanHit(row pgx.CollectableRow) (brain.ScoredID, error) {
	var h brain.ScoredID
	err := row.Scan(&h.ID, &h.Title, &h.Content, &h.ParentID, &h.Position, &h.UpdatedAt, &h.Score)
	return h, err
}
