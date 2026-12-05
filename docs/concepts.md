# Concepts

This page explains the words the rest of the documentation uses.

## Session

A **session** is one long-lived conversation with an agent. You create it with `Engine.CreateSession`, send it prompts, and close it with `Close`. Between prompts it waits and uses no compute.

A session is durable. Its runtime records the result of each step, so after a crash or a deploy the session continues from the last finished step on any machine. A step that finished never runs again.

`*engine.Engine` is the only API your backend needs:

| Method | Does |
|---|---|
| `CreateSession` | Starts a session. `State` sets values that tools read with `CallContext.StateGet`. |
| `Prompt` | Sends a user message. A prompt sent while a turn runs waits in a queue for that turn to reach a safe point. |
| `Resume` | Answers the question that a paused turn is waiting for. |
| `Subscribe` | Streams the session's events from a sequence number. |
| `Cancel` | Stops the running turn and the session's children. The session stays open. |
| `Close` | Ends the session and deletes what it saved. |
| `Status`, `Head`, `Jobs` | Report the session's state, its latest event, and its child sessions. |

## Turn

A **turn** is the work that one prompt starts: the agent calls the model, runs the tools the model asks for, and repeats until the model answers without a tool call. A turn ends with `EventComplete` or `EventError`.

A turn can **park**: a tool asks the user something and the turn waits for `Resume`. While it waits, `Status` is `running` and `Waiting` is true. The client gets an `EventInterrupt` event with the question.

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

The **harness** (`tacklr.Harness`) does the work of each step. It holds only the agent's configuration: its model, tools, MCP clients, specialists, skills and search scope, never a session's State. You do not create it: the engine checks your `AgentOptions` once, in `engine.New`, and builds a harness for each session's MCP servers, which it keeps for the session's life.

The engine decides which step comes next, from the session's phase (idle, running, parked on a question, or closed) and the wake it takes. Each step's entry in the session's log holds its result and the engine's state after it, so a session that runs again loads the state at its log's tail and goes on; nothing is computed again. What a step does to other sessions (start a job, cancel one, tell the parent how the session ended, close the children of a closed session) is written with its entry, in one atomic ledger write: the new sessions and the wakes in their logs are there exactly when the step is. What it asks of the brain (save a record, forget a closed session's messages) is data in its entry, carried out once the entry is logged. A step that cannot log its write, or a brain write that fails, stops the run, which goes on from the log after a backoff.

## Context window

The **context window** is the list of messages the model gets with each request. Tacklr keeps it small:

- **Plans.** The agent writes a plan and a to-do list with `create_plan`. The plan stays at the top of the window.
- **Hand-offs.** When the agent completes a to-do with `complete_todo` and other to-dos are still open, the model writes a short hand-off, and the window becomes the user's goal, the plan, and the hand-off.
- **Collapse.** When the window grows past 85% of its size, the history becomes one summary.
- **Cuts.** When one round is still too large, its largest tool results are cut, and the full text is kept where the agent can read it.

With a knowledge store, the messages that leave the window stay searchable for that session. See [Context window](context.md) for the details.

## Specialists and jobs

A **specialist** is another agent that the main agent can start with the `spawn_specialist` tool. It runs as a **child session** with its own model, tools, and instructions, and returns only its answer.

A **job** is long work that is not an agent, such as a data export. A tool starts it with `CallContext.Schedule`, and it also runs as a child session.

The main agent can wait for a child's result, or continue and get the result later. See [Sessions in production](session.md#specialists-and-jobs).

## Events

`Subscribe` sends two kinds of event:

- **Durable events** are stored in the session's log: complete messages and reasoning, tool calls, tool results, plan updates, questions (`EventInterrupt`), and turn ends.
- **Live events** are not stored: pieces of a message as the model writes it (`Event.Delta` is true), and tool progress. They go straight to the clients that listen at that moment.

A turn's error is an `EventError` whose `Failure` holds its text and, for a failure a client acts on, its `Kind`: `session.FailRefused`, `session.FailMaxTokens`, `session.FailContextLength`, or `session.FailCancelled`. `Status.Result` holds the failure's text.

## Backend, engine, and ledger

| Part | Runs | State |
|---|---|---|
| **Backend** | Your API. It calls the `*engine.Engine`. | None |
| **Engine** | The sessions, a goroutine for each that has work, in your backend's process. | The State and harness of each session it runs |
| **Ledger** | Postgres, or memory for tests. | Each session's log, with the State rows each step changed |
| **Stores** | Postgres, or in-memory stores for tests. | Sealed credentials, knowledge |

A program links only the adapters it imports.
