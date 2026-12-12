package brain

import (
	"context"
	"maps"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// The engine's limits. Ranking, fusion within a backend, recency decay
// and embedding are each backend's own options.
const (
	// candidateK is how many hits Engine asks each source for before it
	// fuses and pages them.
	candidateK = 40
	// evidenceN is how many of a record's best parts it quotes as
	// evidence.
	evidenceN = 3
	// defaultLimit and maxLimit bound a page.
	defaultLimit = 10
	maxLimit     = 50
	// siblingRadius is how many positions around a part Related lists its
	// siblings.
	siblingRadius = 5
	// frontierK is how many records one hop of a graph walk continues
	// from.
	frontierK = 1000
	// maxExpandHops is the most Depth of Related.
	maxExpandHops = 4
	// maxResultSetSize is the most records one search keeps.
	maxResultSetSize = 1000
)

// Config is what an Engine runs with: its knowledge graph (nil: none),
// which receives every committed write of a record, ranks objects and
// links for Search, walks relations for Related and enables Link; its
// kinds, which make the kind catalog (none: open mode, any kind goes);
// and the relations Link may create, each between records of the kinds
// it names (none: any relation goes).
type Config struct {
	Graph     Graph
	Kinds     []knowledge.KindSpec
	Relations []knowledge.RelationSpec
}

// Engine is the boundary over a Store and an optional Graph. It validates
// requests, shapes index text from the kind catalog, writes the store and
// then the graph, fuses the backends' ranked lists, reads every result from
// the store, and pages. The backends own retrieval.
type Engine struct {
	store     Store
	graph     Graph
	relations []knowledge.RelationSpec
	kinds     knowledge.KindCatalog
}

// NewEngine builds an Engine over store with cfg. It fails when a kind is
// invalid or repeated.
func NewEngine(store Store, cfg Config) (*Engine, error) {
	kinds, err := newKindCatalog(cfg.Kinds)
	if err != nil {
		return nil, err
	}
	return &Engine{store: store, graph: cfg.Graph, relations: cfg.Relations, kinds: kinds}, nil
}

// Kinds returns a copy of the engine's kind catalog; empty is open mode.
func (e *Engine) Kinds() knowledge.KindCatalog {
	return maps.Clone(e.kinds)
}

func (e *Engine) normalizeLimit(limit int) int {
	if limit <= 0 {
		return defaultLimit
	}
	return min(limit, maxLimit)
}

// checkScope fails when ctx is done or ns is invalid.
func checkScope(ctx context.Context, ns knowledge.Namespace) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ns.Validate()
}
