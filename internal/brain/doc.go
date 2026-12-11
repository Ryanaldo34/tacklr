// Package brain is Tacklr's knowledge-base retrieval engine.
//
// Architecture (search, graph, tools): docs/knowledge.md.
//
// # Public surface
//
// The Tacklr engine builds one Engine (NewEngine) over a Store, adds a
// Graph with WithGraph, and registers kinds with WithKinds. The
// agent-facing operations are the five tools' methods: Search (and Next
// for more), Open, Related, Save and Link. The engine also uses PutTree,
// SoftDelete, PurgeDeleted, Erase, Get, Resolve and SaveSessionMessages. WithRelations
// names the relations Link may write and the kinds at their ends.
// MemoryStore is an in-process store for tests and development. Durable
// backends are injected: brain/postgres.Store and brain/helixgraph.Graph (or
// any backend that passes brain/storetest). An engine builds one for an
// agent host whose registration configures knowledge, and its agents get
// the knowledge tools: search, open and related always, save for its write
// kinds, and link when it has a graph.
//
// The engine brokers between the store and the graph. A missing graph is a
// missing source, not an error: Search and Related return the store's
// results, and only Link needs a graph (ErrUnsupported). Every committed
// write of a record goes to the store, then the graph, then the audit
// record.
//
// A store implements Store and passes storetest.Run; a graph implements
// Graph and passes storetest.RunGraph. The backend owns its retrieval: its own
// Embedder, channels, ranking and fusion, filters, and the scope and readers
// rules. Engine owns orchestration and domain rules: validation, the kind
// catalog and the text that represents an object (Indexed), content-derived
// part ids, the write order, fusing the sources by reciprocal rank, reading
// every result from the store (the source of truth), promoting parts to
// their records, paging and audit. Backend authors can reuse
// Embedding (batched, bounded embedding with EmbedBatches for tree writes),
// Ranking (RRF fusion with recency decay) and the FilterPlan Engine passes
// (filter evaluation and translation).
//
// This package does not import postgres, helixgraph, the harness, session,
// or telemetry; Scope is passed in by the caller.
//
// # Search
//
// Search takes free text, an optional kind and filters, and returns one
// ranked list: records (with the parts that matched as evidence) and, with
// a graph and no kind or filters, links whose notes matched. The store ranks
// records and parts; the graph ranks objects and links; Engine fuses the
// lists and reads each result from the store. A UUID query returns that
// object; a query in double quotes is matched literally. Filters test the
// record (for a part, its parent). Each page carries facets (the kinds and
// common field values among its objects) and a Rest that Next pages
// through; the agent tools keep the last Rest of each tool in the session's
// checkpoint, so a tool call with more continues it.
//
// Related returns a record's children (or a part's parent and nearby parts)
// and, with a graph, the records its relations reach, each tagged with how
// it is related. The store reads a page of children at a time and the graph
// filters the walk before it fills a page; Next continues each from a
// cursor, so every child and neighbor is reachable; Count reports the
// totals. Search with Near ranks only the records a walk
// reaches. Open reads one object in full with its kind's fields.
//
// # Kind schemas (host migrations)
//
// Object kinds are host/user-defined for determinism. Register them with
// WithKinds; the catalog is fixed for the engine's life. PersistKinds (and
// postgres.Store.Setup) keeps them in the store, and Store.ListKinds reads
// them back for the next engine. Agent-defined kinds are out of scope. The tools take the
// registered record kinds as a JSON-schema enum; errors on an unknown kind or
// filter name the valid choices.
//
// # Explicit writes (no handoff side effects)
//
// Durable product objects are written via Engine.Save / PutTree / SoftDelete
// or the save tool. A plan handoff saves the exact live window
// with Engine.SaveSessionMessages: a KindSessionWindow record whose parts
// are the messages, under the host namespace plus the session id at the tail
// (Namespace.ForSession). They are not the harness checkpoint. Only a scope
// whose SessionID names the session reads them, and its searches rank them
// next to host-namespace knowledge. PutTree attaches corpus chunks under a parent. It
// streams the parts, embeds only those whose content changed (part ids come
// from content), stages them in batches, and swaps them in with one atomic
// commit.
//
// # Isolation
//
// Every Engine and store call takes a Scope with a non-empty Namespace; an
// empty one fails with ErrInvalid. The namespace's first attr is the tenant:
// a scope reaches only rows with the same tenant, and stores match it by
// equality before anything else. Writes are guarded: an object must lie
// inside the scope, and an id already held outside the scope returns
// ErrNotFound, so a tenant cannot overwrite another tenant's row. Objects with
// Readers (source ACLs) are visible only to scopes holding one of those
// Principals, in the store and in the graph: an object the caller cannot read
// takes no ranking slot, nor does an edge that touches it, and no walk goes
// through it. PurgeDeleted and Erase hard-delete for retention and erasure;
// PurgeDeleted also removes session windows last saved before its cutoff.
// Erase erases the graph by scope first, so a
// retry finishes an erase that failed part way. WithAudit records every
// served read and write.
//
// Index text: parents are represented by EntityIndexText, parts by IndexText
// with the parent title prefix. Each backend embeds it with its own
// Embedder (none: text only); a backend's vector dimension is its own option
// (postgres.Options.EmbeddingDim, helixgraph.Options.Dimension). A write
// whose text does not embed fails; a search whose query does not embed is
// answered by its words.
//
// # Boot sketch
//
//	emb := brain.Embedding{Embedder: myEmbedder}
//	opts := postgres.Options{EmbeddingDim: 1536, Embedding: emb}
//	cfg, err := pgxpool.ParseConfig(dsn)
//	if err := postgres.Configure(cfg, opts); err != nil { return err }
//	pool, err := pgxpool.NewWithConfig(ctx, cfg)
//	store, err := postgres.Open(pool, opts)
//	if err := store.Setup(ctx, specs...); err != nil { return err }
//	client, err := helix.NewClient(helixURL)
//	g, err := helixgraph.Open(ctx, client, helixgraph.Options{Dimension: 1536, EdgeRelations: []string{"about"}, Embedding: emb})
//	kinds, err := store.ListKinds(ctx)
//	eng, err := brain.NewEngine(store, brain.WithGraph(g), brain.WithKinds(kinds...))
//
// Integration tests need Docker (Testcontainers):
//   - postgres.Store: pgvector/pgvector (internal/pgtest.Image)
//   - helixgraph: ghcr.io/helixdb/helixdb:v0.0.12 (in-memory)
package brain
