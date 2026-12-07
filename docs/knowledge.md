# Knowledge

The knowledge store (package `brain`) is a database the agent can search. The agent saves records, links them, and finds them later, in the same session or another. The agent searches when it needs a fact, so the store's content does not fill the context window.

It holds three things:

- **Records** of the kinds you define, such as `Deal`, `Person`, or `Note`.
- **File records**: records your code writes for workspace files, with their path, so the agent can name a record by its file's path.
- **Session messages**: the messages that left a session's context window, so that the session can still search them.

## Set it up

For tests and development, use the in-memory store:

```go
note := brain.KindSpec{Kind: "Note", Description: "A fact worth keeping", IsParent: true}
eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithKinds(note))
ns, err := brain.ParseNamespace("org", "acme")

agent.Brain = eng
agent.SearchNamespace = ns
```

The tools are your agent host's: set `tacklr.AgentHost.Knowledge`, with the kinds its agents may save in `WriteKinds`. The engine binds each call to the session's scope.

In production, use Postgres (`brain/postgres`) and, for links between records, an optional Helix graph (`brain/helixgraph`):

```go
emb := brain.Embedding{Embedder: myEmbedder} // your embedding client: Embed(ctx, texts) and Model()

opts := postgres.Options{EmbeddingDim: 1536, Embedding: emb}
cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
err = postgres.Configure(cfg, opts) // sets what each connection needs
pool, err := pgxpool.NewWithConfig(ctx, cfg)
store, err := postgres.Open(pool, opts)
err = store.Setup(ctx, kinds...) // creates what is missing; run on each deploy

client, err := helix.NewClient(helixURL)
graph, err := helixgraph.Open(ctx, client, helixgraph.Options{
	Dimension:     1536,
	EdgeRelations: []string{"about", "has_contact"}, // relations whose notes search can rank
	Embedding:     emb,
})

kinds, err = store.ListKinds(ctx) // what Setup stored
eng, err := brain.NewEngine(store, brain.WithGraph(graph), brain.WithKinds(kinds...))
```

- Tacklr has no embedding client. Without an `Embedder`, search ranks by words only.
- `EmbeddingDim` and `Dimension` must match your embedder. `Setup` fails when the existing vector column has another size.
- The store and the graph can share one `Embedder`. Each stores the model name with every vector and compares only vectors of the same model.
- The pool is yours, and `ledger/postgres` can share it. A transaction-mode pooler must support prepared statements; otherwise use a direct connection.

## Kinds

You define the kinds of record. A `KindSpec` names the kind and its fields:

```go
deal := brain.KindSpec{
	Kind:        "Deal",
	Description: "A sales opportunity",
	IsParent:    true,
	Fields: []brain.FieldSpec{
		{Name: "stage", Type: brain.FieldTypeString, Enum: []string{"open", "won", "lost"}, Required: true},
		{Name: "amount", Type: brain.FieldTypeNumber},
	},
}
```

- With no kinds registered, the store accepts any kind and any properties.
- With kinds registered, an unknown kind, an unknown property, or a missing required property fails the write.
- A parent kind (`IsParent`) is a record. A part kind (`IsPart`) is a piece of a record, such as a chunk of a file.
- Register kinds with `brain.WithKinds`. An engine's kinds are fixed once `NewEngine` returns; build a new engine to change them.
- `brain.PersistKinds` (and `postgres.Store.Setup`) keeps kinds in the store; `Store.ListKinds` reads them back.
- `open` shows an object's kind with its fields when the kind is registered.

## Namespaces and access

Every record belongs to a **namespace**: an ordered list of named values, such as `org=acme, team=west`.

- `AgentOptions.SearchNamespace` is the widest namespace the session can read or write. It is required with `Brain`, unless `SessionScope` is set. A tool call can narrow it, but cannot widen it.
- `AgentOptions.SessionScope` gives each session its own namespace and principals, for an agent that serves many tenants or users. The runtime calls it with the session's id when it builds the session's harness and when it deletes the session's messages. A child session's id starts with its parent's id, so the host can give a child its parent's scope.
- The first value is the **tenant**. A search reaches only records with the same tenant. Every store enforces the tenant with an index, so one tenant's data never ranks in another's search.
- A record from another namespace looks like a record that does not exist.
- A record with `Readers` is visible only to callers whose `AgentOptions.SearchPrincipals` (the user's and groups' ids, or the principals `SessionScope` gives) include one of them.

## The agent's tools

| Tool | Use it to |
|---|---|
| `search` | Find records, file records, links, and earlier messages. |
| `open` | Read a whole record by its id or a file record's path, with its kind's fields. |
| `related` | List a record's parts, its parent, and the records linked to it. |
| `save` | Write a record of a kind in `Knowledge.WriteKinds`. Its description lists each of those kinds with its registered description and fields. Registered only when that list is not empty. |
| `link` | Add or remove a link between two records, with a note and a role. With `brain.WithRelations` on the engine, it offers only those relations and describes each and the kinds at its ends, and the engine refuses a link between other kinds. Registered only with a graph. |

The agent usually works in this order: `search` to find candidates, `search` with a kind and filters to narrow, `open` or `related` to read and walk, then `run_command` on a file's path to see its current content.

## Search

`search` returns one ranked list of records and links.

- **Free text** searches every source at once: keywords and vectors in the store, and records and link notes in the graph. The lists are merged with reciprocal rank fusion.
- **A query in double quotes** matches the words exactly, without vectors or the graph.
- **A record id** returns that record.
- **A kind or filters with no query** lists the matching records, newest first.
- **`within`** searches only the parts of one record or file record.
- **`near`** searches only the records linked to one record, up to `depth` links away, for example "what in this deal's neighborhood mentions the budget". It needs a graph.

A record's matching parts do not appear as results of their own. They are attached to their record as **evidence**: the part's id, title, position and a snippet around the match. The agent opens the part, or reads that part of the file with `run_command`.

Filters test the record. The filter keys are `kind`, `title`, `created_after`, `created_before`, `updated_after`, `updated_before`, and the kind's own fields. A wrong kind or filter fails with an error that lists the valid choices, so the model can correct its call. Each page says whether there is `more`, and `more: true` returns the next page of the tool's last call, also after the session restarts.

| Setting | Default | Option |
|---|---|---|
| Candidates from each source | 40 | `EngineConfig.CandidateK` |
| Page size | 10, at most 50 | `EngineConfig.DefaultLimit`, `MaxLimit` |
| Evidence on each result | 3 snippets of 240 characters | `EngineConfig.EvidenceN`, `SnippetCap` |
| Newer records rank higher | No | `brain.Ranking.Decay` on the store or the graph |

## Related records and links

`related` follows two kinds of connection:

- **Containment**: a record's parts, a page at a time, or a part's parent and the parts within `EngineConfig.SiblingRadius` positions of it (`child`, `parent`, `sibling`).
- **Links**: labeled edges in the graph, such as `Deal has_contact Person`, each with an optional note. `related` follows them up to 4 hops, and each result says which record it came through.

The agent can narrow a walk with `relations`, `direction` (`out` or `in`), `kind`, and a link `status`. The graph applies every condition before it fills a page, so a page holds only matching records. Results come nearest first, then newest first. `more` pages through the whole neighborhood, also after the session restarts, and `counts` give the total and the number for each relation, so the agent knows how much a page leaves out.

One hop follows at most `EngineConfig.FrontierK` records (default 1,000) to the next hop. When a hop reaches more, the result says `truncated`, and the agent should narrow the walk.

Hosts call `Engine.Related` with the same options and more: `Edges` filters links by status, role, confidence, and update time, and `Filters` takes every search filter.

`link` needs both records to exist in the namespace. It cannot link parts, and a file can be linked by path only once your code has written its record. A link's note is indexed, so `search` finds the link by what the note says. With Helix, list the relation in `EdgeRelations` for its notes to rank.

Without a graph, `related` returns containment only, and the agent has no `link` tool.

## File records

A tool argument that takes a record id also takes an absolute workspace path: the engine resolves it to the record whose `vfs_path` property (`brain.PropVFSPath`) holds that path. Your code writes such a record with `Engine.PutTree`, as a record of your own kind with the file's text in parts, and sets `vfs_path` on it. Any kind may carry `vfs_path` without declaring it, and it stays out of the record's index text. A path no record holds fails with `ErrNotFound`.

Do not also write the same content as another record: search would return it twice.

## Session messages

When a session's window collapses or hands off, the messages that leave it are saved as **session messages** first: one `SessionWindow` record per window, with a `SessionMessage` part per message. They are in the session's own namespace (the host namespace plus `session=<id>`), so `search` in that session finds them and no other session does. Closing the session erases them, and `PurgeDeleted` removes windows last saved before its cutoff.

## When something fails

| Situation | Result |
|---|---|
| The embedder fails while saving | The write fails and leaves nothing behind, a session window too. |
| The embedder fails while searching | The search ranks by words only. |
| The graph fails while searching | The error is logged and the store's results return. |
| The graph write fails after the store write | The record stays in the store, and the error wraps `brain.ErrGraphPut`. Save it again after you fix the graph. |
| Two writers write one record tree at once | The second gets `ErrConflict`. |
| A tree write fails part-way | The previous parts stay until a new set commits. |
| The embedding model changes | Old vectors drop out of vector search, and the next write of a tree embeds its parts again. |

To delete data, `SoftDelete` hides a record, `PurgeDeleted` deletes hidden data and old session windows, and `Erase` deletes everything under a scope from the graph first, then the store. `brain.WithAudit` records every read and write.

## Write a backend

A backend implements `brain.Store`, and optionally `brain.Graph`. The engine gives a backend whole requests, so a database with native hybrid search, filters, or embedding can use them. The engine validates every request first (scope, objects, tree parts, session windows, filters), so a backend checks only what needs its rows, such as an id another tenant already holds. For a database that lacks a feature, `brain` has helpers:

| Missing feature | Helper |
|---|---|
| Embedding | `brain.Embedding.Index`, `EmbedBatches` |
| Rank fusion and recency decay | `brain.Ranking.Fuse`, `FuseEdges`, `TitleFirst` |
| Native filters | The validated `FilterPlan` the engine passes, which matches in process or lists its conditions to translate |
| Tenant and reader checks | `Scope.CanRead`, `Namespace.Covers` |

Prove a backend with the shared contract tests: `storetest.Run(t, newStore)` and `storetest.RunGraph(t, newGraph)`. The memory store, `brain/postgres`, and `brain/helixgraph` pass them.
