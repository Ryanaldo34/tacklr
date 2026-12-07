# Concepts

This page explains the words the rest of the documentation uses.

## Session

A **session** is one long-lived conversation with an agent. You create it with `Engine.CreateSession`, send it prompts, and close it with `Close`. Between prompts it waits and uses no compute.

A session is durable. Its runtime records the result of each step, so after a crash or a deploy the session continues from the last finished step, on the engine that owns it: the one at the address that created it. A step that finished never runs again. A tool call that was cut off runs again from the top, and each of its side effects that ended returns its recorded outcome instead of running again (see [Side effects](tools.md#side-effects)).

`*engine.Engine` is the only API your backend needs:

| Method | Does |
|---|---|
| `CreateSession` | Starts a session. `State` sets values that tools read with `CallContext.StateGet`. |
| `Prompt` | Sends a user message. A prompt sent while a turn runs waits in a queue for that turn to reach a safe point. |
| `Resume` | Answers an open ask of a parked turn by its call id, or changes its folders. |
| `Renewed` | Tells a session that waits for credentials that your store holds new ones. |
| `Subscribe` | Streams the session's events from a sequence number. |
| `Interrupt` | Stops the running turn at once: its model request and tool calls end, each call with an interrupted result. It parks the turn as interrupted, which the next prompt resumes, or with `Cancel` ends it. `StopJobs` also stops the session's jobs and specialists. The session stays open. |
| `Close` | Interrupts the turn, ends the session at once, and deletes what it saved. |
| `Status`, `Head`, `Jobs` | Report the session's status, the sequence of the last entry of its log, and its running jobs and specialists. |

## Turn

A **turn** is the work that one prompt starts: the agent calls the model, runs the tools the model asks for, and repeats until the model answers without a tool call. A turn ends with `EventComplete` or `EventError`.

A turn can **park**: the harness asks the user for permission before a call its tool's middleware asks for runs (see [Tools](tools.md#middleware)), or the model asks a question with `ask_user`. Only the harness parks, never a tool: a tool runs once, start to finish. All the asks of one reply are raised at once, each as an `EventAsk` event with its typed `Ask`; the reply's other calls run meanwhile. While the turn waits, `Status` is `running` and `Status.Asks` lists the open asks. `Resume` answers one by its call id, and the round goes on when every call has its result.

A turn can also **wait for credentials**. Tacklr never stores a token: it reads the user's credentials from your agent host's `credential.Credentials`, and refreshes one that expires with it. A tool call whose credential cannot be refreshed (a `*credential.Expired` naming it, from a tool's side effect, an MCP server's connect, Drive or Microsoft Graph, or a sandbox script that hit it) does not fail the turn and gets no result. An expiry that names no credential has nothing to wait for and fails the turn. The step's entry records the wait and what lapsed, so a session that stops comes back waiting; the other calls of the step keep their results. Its clients get one `EventExpired` event naming the lapsed credentials, and `Status.Expired` shows them. Once your store holds new tokens, `Renewed` runs the call again, and so does a `Prompt` or `Resume`. A cancel (`Interrupt` with `Cancel`) and `Close` end the wait as usual.

## Round

A **round** is a user message, or one model reply together with a result for each tool call in it. The context window holds only complete rounds, so the model never sees a tool call without its result.

The tool calls of one reply run in parallel. The round commits when the last call has its result.

## Steps and the harness

The engine runs a session as three kinds of step:

| Step | Does |
|---|---|
| `Infer` | Sends one model request on the session's context window. |
| `Tool` | Runs one tool call. |
| `Commit` | Adds a complete round to the context window, with what its calls wrote. |

The session's **State** (`tacklr.State`) is a value: its context window, plan, user state, permission answers and search cursors. Each step takes it; `Commit` and `Infer` return the next one. The engine holds it for each session, and the step's log entry keeps only the rows the step changed, so a round adds only its new messages. The State as of any entry of the log can be loaded again (`ledger.Store.State` and `tacklr.LoadState`), so a step can run again on it, for example with a changed prompt or tool.

The **harness** (`tacklr.Harness`) does the work of each step. It holds only the agent's configuration: its model, tools, MCP clients, specialists, skills and search scope, never a session's State. Its tool calls run on its `tacklr.ToolRunner`, which holds the tools, their middleware and resources and the session's credentials but no model, so a tool step needs no model; `NewToolRunner` builds one alone. You do not create it: the engine builds it from the active agent host's registration and the session's MCP servers, and keeps it while the session is in memory and neither changes.

The engine decides which step comes next, from the session's phase (idle, running, parked on its asks, waiting for credentials, interrupted, or closed) and the wake it takes. Each step's entry in the session's log holds its result and the engine's state after it, so a session that runs again loads the state at its log's tail and goes on; nothing is computed again. What a step does to other sessions (start a job, cancel one, tell the parent how the session ended, close the children of a closed session) is written with its entry, in one atomic ledger write: the new sessions and the wakes in their logs are there exactly when the step is. What it asks of the brain to save is data in its entry, carried out once the entry is logged; a closed session's messages are forgotten in a step of their own, before its close is logged. A step that cannot log its write, or a brain write that fails, stops the run, which goes on from the log after a backoff.

## Context window

The **context window** is the list of messages the model gets with each request. Tacklr keeps it small:

- **Plans.** The agent writes a plan and a to-do list with `create_plan`. The plan stays at the top of the window.
- **Hand-offs.** When the agent completes a to-do with `complete_todo` and other to-dos are still open, the model writes a short hand-off, and the window becomes the user's goal, the plan, and the hand-off.
- **Collapse.** When the window grows past 85% of its size, the history becomes one summary.
- **Cuts.** When one round is still too large, its largest tool results are cut, and the full text is kept where the agent can read it.

With a knowledge store, the messages that leave the window stay searchable for that session. See [Context window](context.md) for the details.

## Specialists and jobs

A **specialist** is another agent that the main agent can start with the `spawn_specialist` tool. It runs as a **child session** with its own model, tools, and instructions, and returns only its answer. It starts from its task alone, or with `fork`, from a copy of the main agent's conversation.

A **job** is long work that is not an agent, such as a data export: a side effect a tool queues with `CallContext.Queue`. It runs in the background in the session's process, and its output arrives as a message.

The main agent can wait for a specialist's result, or continue and get the result later. See [Sessions in production](session.md#specialists-and-jobs).

## Events

`Subscribe` sends two kinds of event:

- **Durable events** are stored in the session's log: complete messages and reasoning, tool calls, tool results, plan updates, asks (`EventAsk`), waits for credentials (`EventExpired`), and turn ends.
- **Live events** are not stored: pieces of a message as the model writes it (`Event.Delta` is true), and tool progress. They go straight to the clients that listen at that moment.

A turn's error is an `EventError` whose `Failure` holds its text and, for a failure a client acts on, its `Kind`: `session.FailRefused`, `session.FailMaxTokens`, `session.FailContextLength`, or `session.FailCancelled`. `Status.Result` holds the failure's text.

## Backend, engine, and ledger

| Part | Runs | State |
|---|---|---|
| **Backend** | Your API. It calls the `*engine.Engine`. | None |
| **Engine** | The sessions, a goroutine for each that has work, in your backend's process. | The State and harness of each session it runs |
| **Ledger** | Postgres, or memory for tests. | Each session's log, with the State rows each step changed |
| **Stores** | Postgres, or in-memory stores for tests. | Knowledge |
| **Credentials** | Your store of your users' tokens, behind your agent host's `credential.Credentials`. | The tokens, never in Tacklr |

A program links only the adapters it imports.
