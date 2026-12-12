package brain

import (
	"cmp"
	"context"
	"maps"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// EngineConfig holds engine-owned knobs (not tool arguments). Ranking,
// fusion within a backend, recency decay and embedding are each backend's
// own options. SnippetCap is the evidence quote length in runes (0 selects
// 240). CandidateK is how many hits Engine asks each source for before it
// fuses and pages them.
type EngineConfig struct {
	CandidateK       int
	EvidenceN        int
	SnippetCap       int
	DefaultLimit     int
	MaxLimit         int
	SiblingRadius    int
	FrontierK        int // max records one hop of a graph walk continues from (default 1000)
	MaxExpandHops    int // max Depth on Related (default 4)
	MaxResultSetSize int
}

// DefaultEngineConfig returns the engine defaults. A zero count on
// EngineConfig takes the matching field from here.
func DefaultEngineConfig() EngineConfig {
	return EngineConfig{
		CandidateK:       40,
		EvidenceN:        3,
		SnippetCap:       defaultSnippetCap,
		DefaultLimit:     10,
		MaxLimit:         50,
		SiblingRadius:    5,
		FrontierK:        1000,
		MaxExpandHops:    4,
		MaxResultSetSize: 1000,
	}
}

func (c EngineConfig) withDefaults() EngineConfig {
	d := DefaultEngineConfig()
	c.CandidateK = cmp.Or(c.CandidateK, d.CandidateK)
	c.EvidenceN = cmp.Or(c.EvidenceN, d.EvidenceN)
	c.SnippetCap = cmp.Or(c.SnippetCap, d.SnippetCap)
	c.DefaultLimit = cmp.Or(c.DefaultLimit, d.DefaultLimit)
	c.MaxLimit = cmp.Or(c.MaxLimit, d.MaxLimit)
	c.SiblingRadius = cmp.Or(c.SiblingRadius, d.SiblingRadius)
	c.FrontierK = cmp.Or(c.FrontierK, d.FrontierK)
	c.MaxExpandHops = cmp.Or(c.MaxExpandHops, d.MaxExpandHops)
	c.MaxResultSetSize = cmp.Or(c.MaxResultSetSize, d.MaxResultSetSize)
	return c
}

// EngineOption configures NewEngine.
type EngineOption func(*Engine)

// WithConfig sets the engine configuration (normalized by NewEngine).
func WithConfig(cfg EngineConfig) EngineOption {
	return func(eng *Engine) { eng.cfg = cfg }
}

// WithGraph adds the knowledge graph: it receives every committed write of
// a record, ranks objects and links for Search, and walks relations for
// Related. It also enables Link.
func WithGraph(g Graph) EngineOption {
	return func(eng *Engine) { eng.graph = g }
}

// WithKinds registers host-defined object kinds; NewEngine fails when one
// is invalid or repeated. A host that keeps its kinds in the store passes
// what Store.ListKinds returns.
func WithKinds(specs ...knowledge.KindSpec) EngineOption {
	return func(eng *Engine) { eng.specs = append(eng.specs, specs...) }
}

// Engine is the boundary over a Store and an optional Graph. It validates
// requests, shapes index text from the kind catalog, writes the store and
// then the graph, fuses the backends' ranked lists, reads every result from
// the store, and pages. The backends own retrieval.
type Engine struct {
	store     Store
	graph     Graph // optional
	relations []knowledge.RelationSpec
	cfg       EngineConfig
	specs     []knowledge.KindSpec
	kinds     knowledge.KindCatalog
}

// NewEngine builds an Engine over store. It fails when a kind is invalid
// or repeated.
func NewEngine(store Store, opts ...EngineOption) (*Engine, error) {
	e := &Engine{store: store, cfg: DefaultEngineConfig()}
	for _, opt := range opts {
		opt(e)
	}
	kinds, err := newKindCatalog(e.specs)
	if err != nil {
		return nil, err
	}
	e.kinds, e.specs = kinds, nil
	e.cfg = e.cfg.withDefaults()
	return e, nil
}

// Kinds returns a copy of the engine's kind catalog; empty is open mode.
func (e *Engine) Kinds() knowledge.KindCatalog {
	return maps.Clone(e.kinds)
}

func (e *Engine) normalizeLimit(limit int) int {
	if limit <= 0 {
		return e.cfg.DefaultLimit
	}
	return min(limit, e.cfg.MaxLimit)
}

// checkScope fails when ctx is done or ns is invalid.
func checkScope(ctx context.Context, ns knowledge.Namespace) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ns.Validate()
}
