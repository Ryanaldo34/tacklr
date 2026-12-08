# Telemetry

Each turn is one OpenTelemetry trace, from your backend's request to the answer. The trace goes through every system the turn touches: your backend's call on the engine, the engine's steps, the model provider, the MCP servers, Postgres, and each specialist's session.

Tacklr follows the OpenTelemetry conventions: GenAI for the agent, model, and tool spans, and the database conventions for Postgres. Span attributes are identifiers and closed enums. Values that change (lengths, counts, error text) go on logs that are linked to the span. Metric labels never include a session id.

## The trace of a turn

```mermaid
flowchart TB
    prompt["your backend's prompt request<br/>(its span, or the traceparent it got)"]
    answer["your backend's resume request"]
    turn1["invoke_agent releases<br/>tacklr.turn.kind prompt · outcome parked"]
    chat1["chat gpt-5-mini · CLIENT"]
    deploy["execute_tool deploy · outcome parked"]
    turn2["invoke_agent releases<br/>kind resume · link → the resume request"]
    search["execute_tool search<br/>gen_ai.tool.type extension"]
    mcp[("MCP server<br/>gets the traceparent")]
    spawn["execute_tool spawn_specialist"]
    child["invoke_agent researcher<br/>tacklr.session.parent"]
    db[("Postgres statements<br/>under each step")]

    prompt --> turn1
    turn1 --> chat1
    turn1 --> deploy
    prompt --> turn2
    answer -.-> turn2
    turn2 --> search --> mcp
    turn2 --> spawn --> child
    turn1 -.-> db
```

| Span | Kind | Where | Static attributes | At its end |
|------|------|-------|-------------------|------------|
| `invoke_agent {agent}` | INTERNAL | The engine's run of the session | `gen_ai.operation.name` invoke_agent, `gen_ai.agent.name`, `gen_ai.conversation.id`, `tacklr.turn.kind`, `tacklr.session.parent` | `tacklr.outcome` (ok, parked, expired, interrupted, cancelled (a cancel or a close), error, stopped: its run stopped on the ledger, a brain write or a shutdown), `error.type` |
| `chat {model}` | CLIENT | Step | `gen_ai.operation.name` chat, `gen_ai.provider.name`, `gen_ai.request.model`, `tacklr.model.phase` | `gen_ai.usage.*`, `error.type`, `http.response.status_code`, `tacklr.error.code` |
| `execute_tool {tool}` | INTERNAL | Step | `gen_ai.tool.name`, `gen_ai.tool.call.id`, `gen_ai.tool.type`, `tacklr.tool.namespace` | `tacklr.outcome`, `error.type`, `tacklr.tool.instruction` (run, ask, deny: what its middleware decided), `tacklr.tool.rewritten` (an `After` changed its result) |
| `run_job {tool}` | INTERNAL | A job a call queued, in the span of the turn that queued it or ran it again | `gen_ai.conversation.id`, `gen_ai.tool.name`, `gen_ai.tool.call.id`, `tacklr.job.key` | `tacklr.outcome` (ok, error, cancelled) |
| `tacklr.context.handoff` | INTERNAL | Step | the session and agent | `tacklr.outcome` (ok, fallback: the model wrote no hand-off, so it was built from the plan) |
| `host_hook {type}` | CLIENT | The engine's request of a host hook (`credentials.get`, `credentials.refresh`, `scope`, `authorize`) of its agent host, in the span of the work that asks it | `tacklr.hook.type` | `tacklr.outcome` (ok, error), the span's status |
| `get_credential` | INTERNAL | A read of a user's credential from the agent host's `credential.Credentials`, in the agent host: a side effect's, or the engine's credentials hook's (an MCP server's connect, a sandbox folder's), in the span of the work that reads it | | `tacklr.credential.provider`, `tacklr.outcome` (ok, expired: the user has none, error) |
| `refresh_credential` | INTERNAL | A refresh of one, in the agent host: a side effect's whose credential expired, or a sandbox folder's, in place, during a run | `tacklr.credential.provider` | `tacklr.outcome` (ok, expired: the user must reconnect, error) |
| `tacklr.sandbox.boot` | INTERNAL | The supervisor's boot of a microVM for a session, in the trace of the call that started the worker | `gen_ai.conversation.id` | the span's status |
| `tacklr.sandbox.run` | INTERNAL | One script's run in the microVM, in the trace of the tool call that sent it | `gen_ai.conversation.id` | the span's status |
| `tacklr.sandbox.open_tree` | INTERNAL | Opening the run's workspace tree from its bindings | | the span's status |
| `tacklr.vfs.{op}` | INTERNAL | A workspace operation on a mount (`stat`, `open`, `put`, `read_dir`, `remove`, `mkdir`), plus `read_range` and `git_clone` | `tacklr.vfs.mount` | the span's status |
| `{method}` | CLIENT | A REST call to Drive, Docs, Sheets, Microsoft Graph or Exa | `http.request.method`, `server.address` | `error.type` (the HTTP status) |
| `helix {op}` | CLIENT | A query to HelixDB | `db.system.name` helixdb, `db.operation.name` | the span's status |

The span of your backend's call is the turn's parent: the turn's `invoke_agent` span is its child. A turn that parks ends its `invoke_agent` span with outcome `parked`, one that waits for the user's credentials with outcome `expired`, and one the user interrupted with outcome `interrupted`; the prompt that resumes it starts a second span in the same trace. The resume is a second `invoke_agent` span in the same trace, with a link to the span of the `Resume` call that answered it. A tool call that asks its user ends its `execute_tool` span with outcome `parked`, and one whose user credentials expired with outcome `expired`.

The other spans are Postgres's and MCP's (below). A token is never in a span or a log. A step has no span of its own: its model requests and tool calls are its spans.

## How the trace crosses each system

| Hop | What carries the trace |
|-----|------------------------|
| Your backend → session | The engine writes the context of each call (`Prompt`, `Resume`, `Interrupt`, `Close`, `Renewed`) into the wake it logs. Call it with the context of your request's span, or extract the caller's `traceparent` into it |
| Turn → its steps | The engine logs the context of the turn's span with the step that starts it, so it outlives a park and a crash. Each step runs in the turn's span; a run that stops ends the turn's span as `stopped`, and the run that goes on with the turn starts a `continue` span linked to it |
| Turn → specialist | The child's first wake, its task, carries the turn's context, and starts the child's turn in it |
| Turn → job | The job's `run_job` span starts in the turn's span; its end, a wake to the session, carries the job's context |
| `run_command` → supervisor | Each run carries the call's trace context to the supervisor, whose folders ask the engine, and the engine the agent host, for their credentials in it |
| Step → model provider, MCP server | `telemetry.Transport` writes the `traceparent` header on each request (both model clients and MCP over HTTP use it), so a gateway or an MCP server continues the trace. It starts no span: `chat` is the model's client span, and package `mcp` starts a client span for each MCP request (`initialize`, `tools/list`, `tools/call {tool}`, with `mcp.method.name` and `tacklr.mcp.server`) |
| Step → Postgres | A CLIENT span for each statement, batch and copy under the step's trace (the OpenTelemetry database conventions), on a pool configured with `ledger/postgres.Configure` or `brain/postgres.Configure` |

Sampling is parent-based in every process (`export.Init`), so each process follows the decision of the trace it joins: a trace is whole or absent.

## Set it up

Each program installs the providers once, before it opens its pool:

```go
shutdown, err := export.Init(ctx, export.Config{ServiceName: "tacklr-runtime"}) // OTEL_EXPORTER_OTLP_ENDPOINT, _PROTOCOL
defer shutdown(context.Background())

// Tacklr's logs, with the trace and span of their context.
slog.SetDefault(slog.New(slog.NewMultiHandler(slog.NewTextHandler(os.Stderr, nil), export.SlogHandler())))

cfg, _ := pgxpool.ParseConfig(dsn)
ledgerpg.Configure(cfg) // a span for each statement
pool, _ := pgxpool.NewWithConfig(ctx, cfg)
```

- `export.Init` installs the W3C propagator (trace context and baggage) and the SDK's tracer provider and, with an endpoint, meter and logger providers that export there over OTLP (gRPC by default, or HTTP); `DisableMetrics` and `DisableLogs` leave those as they are. With no endpoint the tracer still makes spans, so the trace's context reaches the next process, nothing is exported, and the meter and logger providers are no-ops. The default target is one OTLP endpoint (Grafana Alloy or the OpenTelemetry Collector, then Tempo, Loki, Mimir and Grafana). `export.PrometheusMeterProvider` serves metrics for a scrape instead; it fails when your registry refuses its collector.

## Logs

Logs carry what changes within an operation, correlated to its span:

| Log event | Of | Attributes |
|-----------|----|------------|
| `turn.started` | `invoke_agent` | the prompt's length |
| `turn.ended` (error) | `invoke_agent` | the error's text |
| `gen_ai.request` | `chat` | the window's messages and tool pairs, whether it follows tool calls |
| `provider.failed` (error) | `chat` | the error's text (the span has `error.type`, the HTTP status and error code) |
| `tool.failed` (warn) | `execute_tool` | the error's text |
| `tool.instruction` | `execute_tool` | the reason middleware gave its ask or deny |
| `credential.refreshed` | `refresh_credential` | `credential.name` |
| `credential.refresh_failed` (warn) | `refresh_credential` | `credential.name`, the error's text |
| `credential.get_failed` (warn) | `get_credential` | `credential.name`, the error's text |
| `tacklr.context.handoff` | the handoff | the open todos |
| `plan.installed` | the step | the todos and the open todos |

Tacklr's own diagnostics are `slog` records with their context (`slog.WarnContext`, ...), with an `area` field (runtime, harness, model_tasks). With `export.SlogHandler` they reach the same logs, with the trace and span ids.

## Metrics

| Metric | Type | Labels |
|--------|------|--------|
| `tacklr.turn.duration`, `tacklr.turn.total` | histogram (s), counter | `gen_ai.agent.name`, `tacklr.turn.kind`, `outcome` |
| `tacklr.turn.active` | up-down counter | `gen_ai.agent.name`, `tacklr.turn.kind` |
| `gen_ai.client.operation.duration` | histogram (s) | `gen_ai.operation.name`, `gen_ai.provider.name`, `gen_ai.request.model`, `gen_ai.agent.name`, `tacklr.model.phase`, `error.type` |
| `gen_ai.client.token.usage` | histogram ({token}) | the same, `gen_ai.token.type` (input, output, reasoning) |
| `tacklr.tool.calls`, `tacklr.tool.duration` | counter, histogram (s) | `gen_ai.agent.name`, `gen_ai.tool.name`, `tacklr.tool.namespace`, `status` (the call's `tacklr.outcome`: ok, error, parked, expired) |
| `tacklr.park.total` | counter | `gen_ai.agent.name`, `kind` (permission, question) |
| `tacklr.context.handoff.total` | counter | `gen_ai.agent.name`, `outcome` (ok, fallback) |
| `tacklr.context.compress.total` | counter | `gen_ai.agent.name` |
| `tacklr.commit.total` | counter | `outcome` |
| `tacklr.agent_host.failure.total` | counter | `reason` (lost: the agent host's stream was lost; build: what its registration configures could not be built; scope, credentials: its host hook failed) |
| `tacklr.bus.failure.total` | counter | `reason` (publish: the event bus refused a batch; ledger: the session's log could not be read or its published-through mark could not be kept; rejection: a queue command's rejection could not be published). The batch runs again |
| `tacklr.queue.failure.total` | counter | `reason` (receive, ack: the command queue's receive or acknowledgement failed; the queue redelivers) |

The engine records a turn's metrics with its span: a turn a run goes on with after a crash counts again, as kind `continue`.

## For contributors

Package `telemetry` depends only on the OpenTelemetry API and package `model`. `telemetry/credtrace` wraps a `credential.Credentials` in the `get_credential` and `refresh_credential` spans; `tacklr.Serve` wraps the agent host's. `telemetry/export` installs the SDK and the exporters in a program. Start the model and tool spans with the package's starters (`StartModelSpan` with a `ModelCall`, `StartToolSpan` with a `Tool`, ended with the outcome the harness decides), which take the session and the agent as fields, and carry a trace across a boundary with `telemetry.Inject` and `Carrier.Context`. `TestEngine_aTurnIsOneTraceThroughEverySystemItTouches` in `engine` checks the whole trace.
