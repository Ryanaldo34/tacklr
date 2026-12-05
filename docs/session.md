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
sealer, err := session.NewAESGCM(key) // 32 bytes, or your own session.Sealer over a KMS

sessions, err := engine.New(engine.Config{
	Agent:   agent,
	Ledger:  ledger,
	Secrets: &session.SealedSecrets{Store: ledger, Sealer: sealer},
	Addr:    "runtime-1", // this process, as its sessions' owner
})
err = sessions.Recover(ctx) // take back the sessions this address owned
defer sessions.Shutdown(ctx)
```

- **A session** runs in a goroutine of its own while it has work, and stops when it waits: for a prompt, an answer, or a job. The next wake starts it again from its log.
- **Every step is a log entry.** Each model request, commit, tool call and wake is an entry in the session's log in the ledger, appended when it ends, with the events subscribers read. A step that ended never runs again: a session that stops (a crash, a deploy, a failed append) reads its log again and replays the steps it has, then runs the rest.
- **A tool call** appends its own entry when it ends, so a reply whose calls were cut short runs only the calls that did not end.
- **An owner.** Each session has one owner, the engine at `Addr`, which holds its fencing token. An engine asked to prompt, resume, cancel, close or subscribe to a session it does not own takes it over, and the old owner's next append is refused, so it writes nothing more. `Status`, `Jobs` and `Head` read the log and take nothing over. Route each session's requests to one runtime, and keep `Addr` stable across restarts: `Recover` takes back the sessions it owned.

[examples/runtime](../examples/runtime) is a complete deployment: the engine and an HTTP API in one program, on Postgres.

## Stores

| Store | Holds |
|---|---|
| `ledger.Store` | Each session's log, and its State (its context window, plan, state, permission answers and search cursors) as rows the log's steps change. A step writes only the rows it changed, and `State` reads the State as of any entry. `ledger/postgres` keeps it in Postgres, and `ledger/memory` in the process, for tests. |
| `session.SealedStore` | The credentials users send, which `session.SealedSecrets` seals with the session id, so one session's row cannot be opened as another's. `ledger/postgres` keeps them in Postgres beside the ledger, and `session.NewMemorySecretStorage` in the process, for tests. |

To use your own database, implement the interfaces, and run the shared contract tests in `ledger/ledgertest`.

## Credentials

Credentials belong to the work, not to the connection. A client sends them with each prompt:

| Field | Carries |
|---|---|
| `CreateSession.Mounts` | Recipes for the user's folders: provider, name, and folder ids. No secrets. |
| `Prompt.Auth`, `Resume.Auth` | Access tokens, and folders to add or drop. |

The engine puts tokens in `SealedSecrets` before it logs the wake, so tokens are never in the log or the State. A session reads them when it builds its harness, and a child session without its own falls back to its root session's. `Close` deletes them.

`SealedSecrets` holds only these session credentials, such as a user's Google Drive token. Your own service credentials stay in the sources and tools you build.

When a token expires during a turn, the step fails on its first attempt, and the client sends a new token with the next prompt. For MCP servers, inline `Env` and `Headers` are never stored; a `CredentialRef` is resolved by `AgentOptions.MCPCredentialResolver` when the server connects.

Prompts, tool arguments and results are in the log as they are. Encrypt them at rest in your database if you need to.

## Live streaming

`Subscribe` reads a session's events after a sequence, then follows the session as it emits: one stream, in the order the session emitted, with the model's text deltas between the logged events. Deltas go only to the subscribers that listen now and are never stored; a subscriber that joins later, or falls far behind, misses them and reads whole messages from the log. It never misses a logged event.

## Prompts, cancel, and close

- **A prompt during a turn** waits in the session's mailbox. It enters the window between rounds, never between a tool call and its result, and the running turn answers it.
- **`Prompt.Auth` and `Prompt.State`** apply at once. New MCP servers apply when the harness is built next.
- **`Cancel`** stops the turn and the session's children, and drops queued prompts. A commit that is running finishes first. The session stays open for the next prompt.
- **A subscriber that leaves** cancels nothing. The turn goes on, and a new `Subscribe` follows it again, from a sequence or from now.
- **`Close`** waits for the running turn, then stops the children and ends the session. Its cleanup then deletes the session's credentials, closes its children and forgets its saved messages, and runs again after a backoff until it succeeds, across restarts too. Its log stays: `Delete` erases a session's whole tree.

## Specialists and jobs

A job is a **child session** of one of the agent's `Specialists`, with a log of its own, at `{parent}/j/{specialist}/{call}`. A specialist has a `Model` (with its own instructions and tools) or a `Run` func that runs on the job's task, never both. The model starts a job with `spawn_specialist`, a tool with `CallContext.Schedule`. `Engine.Jobs` lists a session's running jobs, the same list the model's `list_children` gets; `Status` reports one, and `Cancel` and `Close` reach them too. A session a host creates with a `Parent` belongs to the parent's tree (it closes and is deleted with it) but is not one of its jobs.

- **Blocking** (`spawn_specialist` with `block`, the default, or `Schedule` with `Wait`): the call waits for the child, and the child's output is the call's result. A model specialist's result is also saved as an `Episode` in the agent's brain.
- **Not blocking**: the call returns at once. When the child ends, its result enters the parent's window as a new message. The turn does not complete while children run.
- **A child that fails** does not fail the parent. The parent gets the failure as the child's result.
- **A question in a child** pauses the child, not the parent. Resume it on the child's id.
- A specialist gets its own workspace on its own session id. It does not share the parent's tools: list them on `Specialist.Tools`.

## Retries and idempotency

A step that fails with `tacklr.ErrNetwork` (a transport failure, or an upstream 408, 429, or 5xx) or a model refusal runs again after a backoff, up to `StepAttempts` times. Any other error stops the step on its first attempt, and the turn sees it.

A step that fails on the ledger or the secret storage is not the step's failure: the session's run stops, waits, reads its log again and goes on, until the store is back.

A step can run more than once before its entry is appended, for example when the process dies. Model requests and tool calls change nothing that a later step reads, so this is safe for them. A tool with a side effect outside Tacklr should use `CallContext.CurrentToolCallID` as its idempotency key.

## Settings

| `engine.Config` | Default | Effect |
|---|---|---|
| `MaxToolCalls` | 32 | The tool calls of one reply that run at once. |
| `MaxChildren` | 1,000 | The jobs one session runs at once. |
| `StepAttempts` | 3 | How many times a step runs. 1 turns retries off. |
| `RetryBackoff` | 1 second | The first wait between attempts, and before a stopped run reads its log again. It doubles, up to 30 seconds. |

A tool's `Timeout` bounds each of its calls. Give the agent its workspace and shell with `sandbox.RunCommand` among its tools; see [Workspace](workspace.md).
