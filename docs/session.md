# Sessions in production

This guide covers running sessions for real users: the engine and its ledger, credentials, live streaming, specialists and jobs. Read [Concepts](concepts.md) first.

## The engine

Package `engine` runs sessions. Your backend drives sessions through its `*engine.Engine` directly, in the same process:

```go
cfg, err := pgxpool.ParseConfig(databaseURL)
ledgerpg.Configure(cfg) // a span for each statement
pool, err := pgxpool.NewWithConfig(ctx, cfg)

ledger, err := ledgerpg.New(pool, ledgerpg.Options{}) // schema "tacklr"
err = ledger.Setup(ctx)                                // creates what is missing; run on each deploy

reg := registry.New(registry.Config{}) // serve it over TLS 1.3 and HTTP/2, verifying client certificates

sessions, err := engine.New(engine.Config{
	Ledger:      ledger,
	Registry: reg,         // where your agent host registers (tacklr.Serve)
	Addr:     "runtime-1", // this process, as its sessions' owner
	Backoff:  time.Second, // the first wait before a stopped run or job runs again; the default
})
err = sessions.Recover(ctx) // take back the sessions this address owns that have not ended
defer sessions.Shutdown(ctx)
```

- **A session** runs in a goroutine of its own while it has work, and stops when it waits: for a prompt, an answer, or a job. Once no subscriber or job keeps it, it leaves memory. The next wake reads it again from its log and starts it.
- **Its lifecycle is in its log.** Besides its turns' events, a session logs an event for each cancel it takes (`EventCancelled`), each interrupt that parks its turn (`EventInterrupted`), each renewal of what it waited for (`EventRenewed`), each job or specialist whose end it gets (`EventDelivered`, with the job's id in `Event.Job` and its output in `Content`), its close (`EventClosed`), and its end (`EventEnded`). Wait on these events instead of polling `Status`.
- **Every step is a log entry.** Each model request, commit, tool call and wake is an entry in the session's log in the ledger, appended when it ends, with the events subscribers read and the session's state after it. A step that ended never runs again: a session that stops (a crash, a deploy, a failed append) loads the state at its log's tail and goes on from there.
- **One write per step, across sessions.** A step's entry, the jobs it starts, and the wakes it sends other sessions (a cancel to a job, a job's end to its parent, a close to each child) are one atomic ledger write: all of it is logged, or none of it. Once it is logged, the engine starts the sessions it created or woke in memory. A crash after the write loses nothing: `Recover` finds the new sessions and their wakes in their logs.
- **Brain writes are data.** Saving to the agent's brain is recorded in the step's entry, then carried out. A crash before it is done carries it out again from the log. Forgetting a closed session's messages is a step of its own, logged once the brain erased them.
- **A tool call** appends its own entry when it ends, so a reply whose calls were cut short runs only the calls that did not end.
- **An owner.** Each session has one owner, the engine at the `Addr` that created it, for its whole life, which the ledger records; a session's children are its owner's too, and only the owner appends to their logs. An engine asked to prompt, resume, interrupt, close, subscribe to, or create a child of a session another address owns returns an `*engine.OwnerError` that names the owner: route the request there. `Status`, `Jobs` and `Head` read the log from any engine: the session's state row and its tail, never its window. Keep `Addr` stable across restarts: `Recover` takes back the sessions it owns that have not ended. A session ends once it is closed, or once a specialist's task ends, and the ledger records it (`ledger.Session.Ended`): `Owned` no longer lists it.
- **A harness per session.** The engine builds a session's harness (its tools, specialists, MCP connections, and what its tools keep open, such as the session's sandbox worker) when the session runs, keeps it while the session is in memory, and builds it again when a prompt changes its MCP servers or another registration becomes active. It closes when the session leaves memory.

## The agent host

Everything a session runs on comes from the active agent host's registration: the engine builds the model clients from its `Models`, the brain from its `Knowledge`, the sandbox client from its `Sandbox` (the first supervisor), and connects its `MCP` servers with the session's own. Its tools, built-ins included, run in the agent host's process. Secrets (API keys, DSNs, PEM keys, MCP headers) stay in the registration, in memory, for its life only.

- **One active registration.** The latest valid one wins. The one it replaces drains: its calls in flight run until they end. A live resource (a model client, the brain, the sandbox client) carries over to the new registration only when its config is byte-equal; otherwise the engine builds it again.
- **No agent host.** `CreateSession` fails with `engine.ErrUnavailable`. A step of a session that exists waits until one registers, and never fails its turn. A step whose agent host stream is lost, whose registration the engine cannot build (a bad DSN, PEM or key), or whose host hook failed (a scope or a credential the agent host could not give) runs again after a backoff (`Config.Backoff`); each such failure is logged and counted in `tacklr.agent_host.failure.total`, by reason (`lost`, `build`, `scope`, `credentials`).

### Host hooks

The engine asks the agent host what only it knows, one request per stream, and keeps none of the answers beyond what logs them. `AgentHost` implements the hooks it sets, and its manifest says which:

| Hook | Set | The engine asks it | Without it |
|---|---|---|---|
| Credentials | `AgentHost.Credentials` | for the tokens it connects with: an MCP server's, and a sandbox folder's, which the supervisor asks the engine for (see [Credentials](#credentials)) | every credential is expired: the session waits for it by name |
| Scope | `AgentHost.Scope` | for the knowledge scope of a session's turn, at its first step | `Knowledge.Namespace` and `Knowledge.Principals` |
| Authorize | `AgentHost.Authorize` | whether a caller of its host API may take an action | the API's mTLS alone admits the caller |

The scope is session state: the turn's first step logs it, and the turn's knowledge tools, its jobs, a job that runs again, and the brain writes of its window (an archive, the close's forget) use the logged one, so an agent host whose answer changes mid-turn does not change the turn. The next turn asks again.
- **An agent.** `session.Create.Agent` names the agent the session runs, and its specialists run it too; empty is the agent host's default agent. `CreateSession` fails with `tacklr.ErrNotFound` for an agent or specialist the agent host does not have. When a newer registration drops the agent or specialist a session runs, its turn fails with failure kind `not_found` (`agent X is not in agent host N V`), and the session works again once a registration has it.

## Stores

| Store | Holds |
|---|---|
| `ledger.Store` | Each session's log, and its State (its context window, plan, state, permission answers and search cursors) as rows the log's steps change. A step writes only the rows it changed, and `State` reads the State as of any entry. One `Append` writes a step's entry with the sessions it creates and the wakes it sends others, all of it or none. `ledger/postgres` keeps it in Postgres, and `ledger/memory` in the process, for tests. |

To use your own database, implement `ledger.Store`, and run the shared contract tests in `ledger/ledgertest`.

## Credentials

Tacklr never stores a credential. Your users' tokens stay in your store, and your agent host gives them, as `AgentHost.Credentials`, a `credential.Credentials`:

```go
type Credentials interface {
	Get(ctx context.Context, session, name string) (credential.Credential, error)
	Refresh(ctx context.Context, session string, stale credential.Credential) (credential.Credential, error)
}
```

- **`session`** is the id of the root of the session's tree: a specialist's session and a job use their root's credentials.
- **`name`** names one credential: a folder's is its name (`mount.ParamName`), so two folders of one provider can be two of the user's accounts; an MCP server's is `mcp:<server>` (`session.MCPCredential`), and a tool's is whatever it asks for.
- **`Get`** is the current credential, `credential.ErrExpired` when the user has none. Tacklr names it: the session waits for that credential.
- **`Refresh`** is a new credential for `stale`, which a source refused or which expires soon; `credential.ErrExpired` when the user must reconnect. Any other error is transient.

Clients send no tokens:

| Field | Carries |
|---|---|
| `session.Create.Mounts` | The user's folders, one per name: provider, name, and folder ids. |
| `Prompt.Auth`, `Resume.Auth` (`session.AuthContext`) | Folders to add, replace by name, or drop by name or provider. |
| `session.Create.MCPServers`, `Prompt.MCPServers` | MCP servers; each is a remote server at its `URL`, and its `Credential` names the header that gets its token. |

A tool reads a credential in a side effect (`Attempt.Credential`, see [Tools](tools.md#side-effects)) in the agent host's process. The engine asks the agent host's credentials hook for an MCP server's when it connects, and for the sandbox folders', which the supervisor asks the engine for (see [Workspace](workspace.md#users-own-folders)); it keeps each token only in the connection or folder that uses it. An agent host with no `Credentials` has none: every credential is expired. Your own service credentials stay in the sources and tools you build.

When a side effect fails with the user's credentials expired, Tacklr refreshes them once and runs it again at once. When a credential cannot refresh, the call that hit it gets no result and the session waits for it, a wait its log records, so it survives a restart: its clients get an `EventExpired` event naming the lapsed credentials, and `Status.Expired` shows them. A job whose credentials lapse waits the same way while the turn goes on. Every wait names its credentials: a folder's name (`mount.ParamName`), an MCP server's `mcp:<server>` (`session.MCPCredential`), or the name a tool's side effect reads. Once your store holds new tokens, call `Renewed(ctx, id, names...)` with the names (`Status.Expired` has them; none is `tacklr.ErrInvalid`) on any session of the tree: every session of the tree, the root and its specialists, whose calls or jobs wait for them runs them again, each from where it stopped. A `Prompt` or a `Resume` that ends a wait renews the whole tree the same way; a cancel and `Close` end the wait. Only user tokens wait: a service credential a source or tool refuses (S3, Azure Blob, an API key) is an ordinary tool error. A request with an MCP server that is not valid fails with `tacklr.ErrInvalid`. A commit or model step whose MCP server's credential expired waits for `mcp:<server>` too, and runs again once it is renewed.

Prompts, tool arguments and results are in the log as they are. Encrypt them at rest in your database if you need to.

## Live streaming

`Subscribe` reads a session's events after a sequence, then follows the session as it emits: one stream, in the order the session emitted, with the model's text deltas between the logged events. Deltas go only to the subscribers that listen now and are never stored; a subscriber that joins later, or falls far behind, misses them and reads whole messages from the log. It never misses a logged event. Two more events are live only, like deltas: a tool's progress update (`EventToolUpdate`), and `EventRetrying`, sent when a side effect's attempt failed and runs again after a backoff, with the call's id in `MessageID` and the side effect's key, its failed attempts, the backoff and the error's kind in `Event.Retrying`.

## Prompts, interrupts, and close

- **A prompt during a turn** is queued by default: it waits in the session's mailbox, the tool calls that run go on, and it enters the window between rounds, never between a tool call and its result, at the turn's next model request. A queued prompt steers a parked turn, or one that waits for credentials, which waits on.
- **`Prompt.Interrupt`** handles the prompt at once: it interrupts the turn (below), then the turn goes on steered by it. The calls a parked turn, or one that waits for credentials, waits on end interrupted too.
- **`Prompt.Auth`** applies from the session's next step, and **`Prompt.State`** with its next commit: a new turn's first one, or the one that commits a prompt that steers a running turn. New MCP servers apply when the harness is built next.
- **`Prompt.AutoApprove`**, when set, turns the session's auto-approve on or off at once, for the calls the session runs after it; `session.Create.AutoApprove` sets it for a new session. Middleware made with `tacklr.UnlessAutoApprove` runs calls without asking while it is on (see [Tools](tools.md#middleware)). The session's log keeps it, so it outlives a restart; `Status.AutoApprove` reports it. A child session does not inherit it.
- **`Interrupt`** stops the running turn at once. Its step stops: a model request in flight ends and its reply is dropped, and every tool call in flight or not run yet ends with the result `<tool>: interrupted by the user`, which the model sees. Side effects that ended keep their records; a call cut short is a failed call, so its state writes are dropped. A commit that is running finishes first. The turn parks as interrupted (`EventInterrupted`, `Status.Interrupted`, span outcome `interrupted`), and the next `Prompt` resumes it, steered by the prompt. With `Interrupt.Cancel` the turn ends as cancelled instead, in any phase, and the prompts queued for it are dropped. `StopJobs`, on an `Interrupt` or a `Prompt`, also stops the session's jobs and specialists. The session stays open.
- **A subscriber that leaves** cancels nothing. The turn goes on, and a new `Subscribe` follows it again, from a sequence or from now. A subscription ends when the engine shuts down, and with an error (`Subscription.Err`) when its session is deleted or can no longer be read from the ledger.
- **`Close`** ends the session at once: it interrupts the running turn, which ends as cancelled, and the step that takes the close stops its jobs and closes every child in the same write. The next step forgets the session's saved messages, under the scope its last turn logged, again after a backoff until it succeeds, across restarts too; only then does the session log `EventClosed` and `EventEnded`, so a subscriber that sees them knows the messages are gone. Its log stays: `Delete` erases a session's whole tree.

## Specialists and jobs

A specialist is a **child session** that runs one of the agent host's specialists the agent may spawn, with its own model, instructions and tools, and a log of its own at `{parent}/j/{specialist}/{unique}`, an id made once when it starts and logged with it. The model starts one with `spawn_specialist`.

- **Blocking** (`block`, the default): the call waits for the child, and the child's output is the call's result. The result is delivered to the parent, and logged for durability.
- **Not blocking**: the call returns at once. When the child ends, its result enters the parent's window as a new message.
- **Fork** (`fork`): the child starts from a copy of the parent's context window and user state as of the spawning step, created in the same write as the step, so the parent's log alone gives the child's start. It does not get the parent's plan or the user's permission answers. Without `fork` it starts from its task alone.
- **A child that fails** does not fail the parent. The parent gets the failure as the child's result.
- **An ask in a child** parks the child, not the parent. Resume it on the child's id.
- A specialist uses its root session's credentials, and its own workspace on its own session id. It does not share the parent's tools: list them on `HostedSpecialist.Tools`.

A job is a long-running side effect a tool queues (see [Jobs](tools.md#jobs)). It runs in a goroutine of the session's, not as a child session: its side effects and its end are records of its call, in the session's log, which keeps the call's records until its last job ended. A restart runs the call's tool again to get each unfinished job back, and the job goes on from its first unfinished side effect.

Jobs and specialists end the same way: the end of one no call waits on enters the window as a new message, and the turn does not complete while any runs. `Engine.Jobs` lists a session's running jobs and specialists, the same list the model's `list_children` gets; `cancel_child` stops one, and `Close` stops them all, and so does an `Interrupt` or a `Prompt` with `StopJobs`. A session a host creates with a `Parent` belongs to the parent's tree (it closes and is deleted with it) but is not on that list.

## Retries and idempotency

A model request, or a count of its tokens, that fails with `tacklr.ErrNetwork` (a transport failure, or an upstream 408, 429, or 5xx) or a model refusal runs again after a backoff, up to 3 attempts unless its model profile's `Retry` says otherwise (see [Models](models.md#errors)). A tool's error is its call's result; a tool runs its own retries in its side effects (see [Side effects](tools.md#side-effects)).

A step that fails on the ledger or a brain write is not the step's failure: the session's run stops, waits, reads its log again and goes on, until the store is back. A job whose side effect or end the ledger refuses runs again the same way, from its records.

A step can run more than once before its entry is appended, for example when the process dies. Model requests and commits change nothing outside the session. A tool call runs again from the top, but each of its side effects that ended returns its logged outcome instead of running again, and one that was retrying goes on with the attempts it has left. Wrap every external effect of a tool in `tacklr.SideEffect`, and pass the key it gets to an API that takes an idempotency key.

## Limits

| Limit | Value |
|---|---|
| Tool calls of one reply that run at once | 32 |
| Attempts of a model request that fails on the network, by default | 3 |
| Wait between attempts, by default, and before a stopped run or job loads its log again (`Config.Backoff`) | 1 second, doubling up to 30 seconds |

A tool's `Timeout` bounds each of its calls. An agent host with a `Sandbox` gives its agents their workspace and shell with `run_command`; see [Workspace](workspace.md).
