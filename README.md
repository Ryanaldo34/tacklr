# Tacklr

[![CI](https://github.com/Ryanaldo34/tacklr/actions/workflows/ci.yml/badge.svg)](https://github.com/Ryanaldo34/tacklr/actions/workflows/ci.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Ryanaldo34/tacklr/main/docs/badges/coverage.json)](https://github.com/Ryanaldo34/tacklr/blob/main/.testcoverage.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/ryanaldo34/tacklr.svg)](https://pkg.go.dev/github.com/ryanaldo34/tacklr)
[![Go Version](https://img.shields.io/github/go-mod/go-version/Ryanaldo34/tacklr)](https://github.com/Ryanaldo34/tacklr/blob/main/go.mod)
[![License](https://img.shields.io/github/license/Ryanaldo34/tacklr)](https://github.com/Ryanaldo34/tacklr/blob/main/LICENSE)

Tacklr is a Linux-based, cloud-native operating and security system for AI agents, written in Go.

## Goals

- **Trust the model.** Models are good enough to do the work with the right prompting and tools; Tacklr gives them a focused context and gets out of the way.
- **Durable by default.** Every session survives crashes and deploys and can wait days for a person, with nothing held only in memory.
- **Secure by construction.** Untrusted, model-written code never runs next to credentials or the network.
- **Small and modular.** Lightweight, decoupled packages, so you link only what you use.
- **Observable end to end.** One trace follows each turn through every system it touches.

## Features

- **Durable sessions.** Each session runs from its own log, so it picks up exactly where it left off, and any point in its history can be replayed or forked.
- **Claude and OpenAI.** Use Claude, any OpenAI-compatible endpoint, or your own model client.
- **Focused context.** The agent plans its work as a to-do list, and its context stays small as the work goes on.
- **People in the loop.** The agent can ask the user a question, and tools can be set to ask permission before they run.
- **Tool middleware.** Attach checks and result rewrites to the tools that need them.
- **Sandboxed code execution.** Model-written scripts run in Firecracker microVMs with no network and no credentials.
- **One workspace.** The agent sees one file tree built from local disk, S3, Azure Blob, Google Drive, or Microsoft 365.
- **Specialists and jobs.** The agent can hand work to specialist agents that run on their own, in parallel.
- **A knowledge store.** Hybrid search, an optional graph, and namespaces for multi-tenant data.
- **Your own backend.** Drive sessions from your API, connect MCP servers, and trace everything with OpenTelemetry.
- **Security policies (planned).** Runtime monitoring, and risky calls sent to security teams to approve or deny.

## Install

```bash
go get github.com/ryanaldo34/tacklr
```

Tacklr runs on Linux. Start with the [getting started guide](docs/getting-started.md).

## Documentation

| Guide | Covers |
|---|---|
| [Getting started](docs/getting-started.md) | A first agent, questions to the user, next steps |
| [Concepts](docs/concepts.md) | Sessions, turns, rounds, plans, specialists, events |
| [Models](docs/models.md) | Claude, OpenAI and compatible endpoints, your own model |
| [Tools](docs/tools.md) | Writing tools, middleware, built-in tools, MCP, skills |
| [Workspace](docs/workspace.md) | The agent's workspace, its sources, and the sandbox |
| [Knowledge](docs/knowledge.md) | The knowledge store: kinds, search, the graph, file indexing |
| [Sessions in production](docs/session.md) | The engine and its ledger, credentials, specialists and jobs |
| [Context window](docs/context.md) | How each request is sized, collapsed, and cut |
| [Telemetry](docs/telemetry.md) | Traces, logs, and metrics for every turn |

API reference: [pkg.go.dev/github.com/ryanaldo34/tacklr](https://pkg.go.dev/github.com/ryanaldo34/tacklr).

## Contributing

Read [AGENTS.md](AGENTS.md) for the coding and testing standards. Tacklr supports Linux only; on a Mac, use a Linux VM.

```bash
make cover          # all tests with the race detector, and the coverage gate
make lint
make sandbox-image  # the sandbox VM image
```

The tests need Docker, and the sandbox tests need `/dev/kvm`.

## License

Apache 2.0. See [LICENSE](LICENSE).
