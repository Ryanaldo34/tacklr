# Getting started

This guide starts from the [quick start program](../README.md#quick-start) in the README and adds one feature at a time: tool arguments, a question to the user, a permission, a workspace, a knowledge store, a specialist, and a production layout.

## Before you start

You need:

- Linux and Go 1.27 or later.
- An API key for Claude (`ANTHROPIC_API_KEY`) or for an OpenAI-compatible endpoint. See [Models](models.md).

## The parts of the first program

The quick start program has three parts:

1. **An agent.** `tacklr.AgentOptions` holds the model, the system prompt, and the tools. Every session runs this agent.
2. **An engine.** `engine.New` runs sessions, and its `*engine.Engine` creates them, sends prompts, and streams their events. Each model request and each tool call is an entry in the session's log, so a step that ended never runs again after a crash.
3. **A ledger.** The engine keeps each session's log in it. The quick start's memory ledger lasts as long as the process; [Go to production](#go-to-production) keeps the logs in Postgres.

## Describe tool arguments

A tool's handler is a Go function. Its optional parameters are a `context.Context`, an arguments struct, and a `*tacklr.CallContext`, in that order. Tacklr builds the JSON Schema that the model sees from the struct's fields:

```go
type searchArgs struct {
	Query string   `json:"query" desc:"Words to search for"`
	Sort  string   `json:"sort" desc:"Result order" enum:"newest,relevance"`
	Limit *int     `json:"limit,omitempty" desc:"Most results to return"`
	Tags  []string `json:"tags"`
}
```

`desc` describes an argument, `enum` lists its values, and a pointer or `omitempty` makes it optional. [Tools](tools.md#arguments) lists every tag.

A handler that returns an error gives the model the error text, and the model can try again. To tell the model exactly how to correct its call, return `tacklr.Correction(err, "Use a date in YYYY-MM-DD format.")`.

## Ask the user a question

The model asks the user itself, with the built-in `ask_user` tool: a question and, optionally, choices. The call parks and the session waits. The client gets an `EventAsk` event whose `Ask` holds the call's id and the question. Answer it with `Resume`, by the call's id, with a choice's index or the user's own text:

```go
func answer(ctx context.Context, sessions *engine.Engine, id session.ID, ev session.Event) error {
	if ev.Ask.Question != nil && len(ev.Ask.Question.Choices) > 0 {
		choice := 0
		return sessions.Resume(ctx, id, engine.Resume{CallID: ev.Ask.CallID, Answer: session.Answer{Choice: &choice}})
	}
	return sessions.Resume(ctx, id, engine.Resume{CallID: ev.Ask.CallID, Answer: session.Answer{Text: "next Tuesday"}})
}
```

The answer is the call's result. A `Resume` with an unknown call id, an answer of the wrong kind or a choice out of range returns `tacklr.ErrInvalid` and changes nothing. When several calls of one reply ask, every ask is raised at once and can be answered in any order; the reply's other calls run meanwhile. A session can wait for an answer for as long as you need: a waiting session is only its log, and runs no goroutine until the answer comes.

## Ask for permission

Tools that change things can ask the user before they run. Give the tool write access, and the `AskPermission` middleware:

```go
tacklr.NewTool(tacklr.ToolConfig{
	Name:        "send_invoice",
	Description: "Email an invoice to a customer.",
	Access:      tacklr.ToolWriteAccess,
	Middleware:  []tacklr.Middleware{tacklr.AskPermission},
	Handler:     sendInvoice,
})
```

The user can allow or reject the call, once or always. A tool with write access also runs only after the agent has made a plan with `create_plan`, so the agent decides what to do before it changes anything. Middleware can also deny a call or rewrite its result, and `tacklr.UnlessAutoApprove` skips the question while the session's auto-approve is on. See [Tools](tools.md#middleware).

## Add a workspace

A workspace gives the agent files under `/workspace`, which it works on with `run_command`: bash scripts in a Firecracker microVM on a sandbox host. Run a sandbox supervisor with your tree, give the engine a client of it, and list the supervisor on your agent host: its agents then have `run_command`.

```go
// On the sandbox host:
sup, err := supervisor.New(supervisor.Config{
	Firecracker: firecracker, Kernel: kernel, Rootfs: rootfs, // make sandbox-image
	TLS: serverTLS,
	Workspace: vfs.Tree(
		vfs.At("work", vfs.Local("/srv/tacklr/work")),            // /workspace/work
		vfs.At("docs", vfs.Local("/srv/tacklr/docs")).ReadOnly(), // /workspace/docs, shared and read-only
	),
})

// In the engine:
agent.Sandbox = sandbox.NewClient("sandbox-host:7443", clientTLS)

// In the agent host:
host.Sandbox = &tacklr.Sandbox{Supervisors: []tacklr.SandboxSupervisor{{Address: "sandbox-host:7443"}}}
```

See [Workspace](workspace.md) for S3, Azure Blob, Google Drive, and Microsoft 365.

## Add a knowledge store

A knowledge store lets the agent save facts and find them later, in this session or another. Set `AgentOptions.Brain`:

```go
func knowledge() (*brain.Engine, brain.Namespace, error) {
	note := brain.KindSpec{Kind: "Note", Description: "A fact worth keeping", IsParent: true}
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithKinds(note))
	if err != nil {
		return nil, nil, err
	}
	ns, err := brain.ParseNamespace("org", "acme")
	return eng, ns, err
}
```

Then set `Brain: eng` and `SearchNamespace: ns` on the agent, and `Knowledge` on your agent host with `WriteKinds: []string{"Note"}`. The agent host's agents get `search`, `open`, `related`, and `save`, and they can read and write only inside the namespace. In production, use `brain/postgres`. See [Knowledge](knowledge.md).

## Add a specialist

A specialist is a second agent with its own instructions, model, and tools. The main agent gives it a task with the built-in `spawn_specialist` tool, and gets back only the specialist's answer. The specialist's work never enters the main agent's context window. Specialists are your agent host's: list them, and name the ones an agent may spawn.

```go
host.Specialists = []tacklr.HostedSpecialist{{
	Name:         "reviewer",
	Description:  "Reviews a change and reports problems.",
	Instructions: "Review the change. Report only real problems.",
	Model:        "main",
}}
host.Agents[0].Specialists = []string{"reviewer"}
```

Each specialist runs as its own child session. See [Sessions in production](session.md#specialists-and-jobs).

## Go to production

In production the engine keeps its logs in Postgres, and your backend serves your users from the same process:

- **Your backend** drives sessions through the `*engine.Engine` behind your own API and users.
- **The engine** runs each session that has work in a goroutine, and logs its steps in the ledger. A runtime that restarts calls `Recover` and goes on with the sessions it owned from their logs.

```go
// ledgerpg is github.com/ryanaldo34/tacklr/ledger/postgres. tokens is your
// store of your users' tokens, as a credential.Credentials (see Sessions in production).
func runtime(ctx context.Context, pool *pgxpool.Pool, tokens credential.Credentials, agent tacklr.AgentOptions) (*engine.Engine, error) {
	ledger, err := ledgerpg.New(pool, ledgerpg.Options{})
	if err == nil {
		err = ledger.Setup(ctx) // creates the tables that do not exist
	}
	if err != nil {
		return nil, err
	}
	e, err := engine.New(ctx, engine.Config{Agent: agent, Ledger: ledger, Credentials: tokens, Addr: "runtime-1"})
	if err != nil {
		return nil, err
	}
	return e, e.Recover(ctx)
}
```

[Sessions in production](session.md) covers the configuration.
