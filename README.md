# Tacklr

[![CI](https://github.com/Ryanaldo34/tacklr/actions/workflows/ci.yml/badge.svg)](https://github.com/Ryanaldo34/tacklr/actions/workflows/ci.yml)
[![SDK coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Ryanaldo34/tacklr/main/docs/badges/coverage.json&label=SDK%20coverage)](https://github.com/Ryanaldo34/tacklr/blob/main/.testcoverage.yml)
[![Engine coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Ryanaldo34/tacklr/main/docs/badges/engine.json&label=engine%20coverage)](https://github.com/Ryanaldo34/tacklr/blob/main/engine/.testcoverage.yml)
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

## Architecture

Tacklr runs as four services. The **engine** runs every session from its log in Postgres and calls the model. Your **agent host**, built with the SDK, defines the agents and runs their tools. The **sandbox supervisor** runs model-written scripts in Firecracker microVMs on a host with `/dev/kvm`. The **file gateway** holds the users' keys and is the only way out to storage.

```mermaid
flowchart LR
    app["Your app"]
    engine["Engine<br/>runs sessions, calls the model"]
    ledger[("Postgres ledger")]
    model["Model provider"]
    host["Agent host<br/>your agents and tools, built with the SDK"]
    subgraph sandbox["Sandbox host: no keys, no network for scripts"]
        supervisor["Supervisor"]
        vm["Firecracker microVM<br/>runs the model's scripts"]
    end
    gateway["File gateway<br/>holds the keys, the only way to storage"]
    storage["Google Drive · Microsoft 365<br/>S3 · Azure Blob · local disk"]
    userfs["Your own filesystems<br/>(planned)"]

    app -->|"host API"| engine
    engine --> ledger
    engine -->|"inference"| model
    engine <-->|"tool calls, credentials"| host
    engine -->|"scripts, grant"| supervisor
    engine <-->|"grant stream: folders, credentials"| gateway
    supervisor <-->|"/workspace over 9P"| vm
    supervisor -->|"file calls with the grant"| gateway
    gateway --> storage
    gateway -.-> userfs
```

The engine opens a grant on the gateway for each sandbox worker, binds the session's folders to it, and answers the gateway's requests for the users' tokens. The supervisor reads and writes a worker's files only with that grant, so a compromised sandbox host reaches only the folders of the workers it was given.

### One turn

The agent runs `grep budget /workspace/drive/plan.docx` on a Google Drive folder its user connected:

```mermaid
sequenceDiagram
    autonumber
    participant App as Your app
    participant E as Engine
    participant M as Model
    participant H as Agent host
    participant G as File gateway
    participant S as Supervisor
    participant VM as microVM
    participant D as Google Drive

    App->>E: send a message
    E->>M: the session's context
    M-->>E: call run_command
    E->>H: run the tool
    H->>E: run the script
    E->>G: bind the session's folders to the grant
    G->>E: the token of drive?
    E->>H: credentials hook
    H-->>E: the user's token
    E-->>G: the token
    G-->>E: bound
    E->>S: run the script
    S->>VM: the script
    VM->>S: read drive/plan.docx
    S->>G: read drive/plan.docx, with the grant
    G->>D: download, with the user's token
    D-->>G: the file
    G-->>S: the file
    S-->>VM: the document as text
    VM-->>S: output and exit code
    S-->>E: output and exit code
    E-->>H: the script's result
    H-->>E: the tool's result
    E->>M: the context with the result
    M-->>E: the answer
    E-->>App: the answer, streamed as it is written
```

The engine logs each step of the turn before it moves on, so a turn cut short by a crash or a deploy picks up from its last step.

## Install

```bash
go get github.com/ryanaldo34/tacklr
```

Tacklr runs on Linux.

## Documentation

API reference: [pkg.go.dev/github.com/ryanaldo34/tacklr](https://pkg.go.dev/github.com/ryanaldo34/tacklr).

## Contributing

Read [AGENTS.md](AGENTS.md) for the coding and testing standards. Tacklr supports Linux only; on a Mac, use a Linux VM.

```bash
make lint cover             # the Go SDK: lint, all tests with the race detector, and the coverage gate
make -C engine lint cover   # the same for the engine, the file gateway and the sandbox supervisor
make e2e                    # real Firecracker microVMs: builds the sandbox image, needs /dev/kvm
```

The tests need Docker. The e2e tests are not part of the suite and never run in CI.

## License

Apache 2.0. See [LICENSE](LICENSE).
