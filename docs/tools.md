# Tools

A tool is a Go function the model can call. This guide covers writing tools, asking the user, the built-in tools, MCP servers, and skills.

## Write a tool

Write a constructor that takes the clients the tool needs and returns a `*tacklr.Tool`. The handler closes over the clients:

```go
func searchRecordsTool(store RecordStore) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{
		Name:        "search_records",
		Description: "Search operational records by keyword.",
		Category:    message.ToolCategorySearch,
		Access:      tacklr.ToolReadAccess,
		Handler: func(ctx context.Context, args searchArgs) (string, error) {
			return store.Search(ctx, args.Query)
		},
	})
}
```

Put the tool on `tacklr.AgentHost.Tools`, and name it in the `Tools` of each agent or specialist that calls it. Its calls run in the agent host's process, and the closure is the tool's client for every session. To change the client, build the tool again and register a new version.

| `ToolConfig` field | Effect |
|---|---|
| `Name` | The name the model calls. Required. |
| `Description` | What the tool does and when to use it. The model reads it. |
| `DisplayName` | A title for clients. It can use the arguments, such as `Search {query}`. |
| `Namespace` | Groups tools. The model calls a namespaced tool `namespace__name`. |
| `Category` | The kind of action (read, edit, search, fetch, execute, ...), for clients. |
| `Access` | `ToolReadAccess`, `ToolWriteAccess`, `ToolExecuteAccess`, or a mix. A tool with write access runs only after the agent has a plan. |
| `Timeout` | The longest one call may run. Zero, the default, sets no limit. The model gets an error and can retry with a smaller request. |
| `AllowParallel` | Whether a call may run with the other calls of the same reply. Nil means yes. Set `new(false)` and a call in a reply with other calls fails without running, so the model makes it alone. The plan tools set it. |
| `Handler` | The function. |

The handler's optional parameters are a `context.Context`, an arguments struct (or a pointer to one), and a `*tacklr.CallContext`, in that order. It returns `(T, error)`: a string result goes to the model as it is, any other type as its JSON.

## Arguments

Tacklr builds the JSON Schema that the model sees from the fields of the arguments struct:

```go
type searchArgs struct {
	Query string   `json:"query" desc:"Words to search for"`
	Sort  string   `json:"sort" desc:"Result order" enum:"newest,relevance"`
	Limit *int     `json:"limit,omitempty" desc:"Most results to return"`
	Tags  []string `json:"tags"`
}
```

| Tag | Effect |
|---|---|
| `json:"name"` | The argument's name. `json:"-"` leaves the field out. |
| `desc:"..."` | The argument's description. |
| `enum:"a,b"` | The values the argument may take. |
| `omitempty` or a pointer | The argument is optional: the model can send `null` for it (an `enum` takes `null` too). |

Every other field is required. Embedded structs are flattened, a `time.Time` is a string and a `[]byte` a base64 string. The schema is strict, so the provider holds the model's arguments to it, unless the struct has a map or an interface field (`map[string]any`, `any`), which a strict schema cannot describe: the tool's schema is then sent as not strict. An MCP server's tools send their server's schema, never strict.

## Results and errors

The string the handler returns is the tool's result, which goes into the context window with the call.

- **An error** gives the model the error's text, and the model can try again. A call that fails changes nothing: its state writes, plan changes, jobs, specialists and cancels are dropped. Only the user's always-allow or always-reject answer to its ask is kept, since it comes from the user.
- **A correction** tells the model how to fix its call: `return "", tacklr.Correction(err, "Use a date in YYYY-MM-DD format.")`.
- **A large result** stays whole when it fits. When a round is too large for the window, its largest results are cut, and the cut result tells the model to run a narrower command or query for the rest.
- **Middleware.** An `After` can redact, shorten or rewrite every tool's result. See [Middleware](#middleware).

## CallContext

`*tacklr.CallContext` is the call's link to its session:

| Method | Does |
|---|---|
| `SessionID()` | The id of the session the call runs in. |
| `RootID()` | The id of the root of the session's tree, whose credentials the call uses. |
| `Bindings()` | The turn's mounts, the same ones the workspace gets. They hold no secret: a tool reads a token in a side effect (`Attempt.Credential`). |
| `Plan()` | The session's todos as this call sees them. |
| `EmitUpdate(text)` | Sends progress to the clients that listen. Progress is not stored. |
| `StateGet`, `StateSet`, `StateDelete` | Read and write the session's key-value state. A call reads its own writes first. Values are stored as JSON, so `StateGet` returns what JSON decodes (a struct comes back as a `map[string]any`). The host sets initial values with `CreateSession.State`, and later with `Prompt.State` or `Resume.State`. |
| `Queue(key, fn)` | Queues a job: a long-running side effect that runs in the background. See [Jobs](#jobs). |

## Side effects

A tool's call runs again from the top when the process crashed before its result was logged. Wrap each external effect of a tool (the send, the charge, the fetch) in `tacklr.SideEffect`, so it runs once for the call:

```go
func SideEffect[T any](rc tacklr.RunContext, key string, retry tacklr.Retry, fn func(ctx context.Context, at tacklr.Attempt) (T, error)) (T, error)
```

`rc` is the call's `*tacklr.CallContext`, or a job's `*tacklr.JobContext` (see [Jobs](#jobs)). Once `fn` ended, its outcome, the value or the terminal error, is logged before `SideEffect` returns. When the call runs again, each `SideEffect` whose key has a logged outcome returns it without running `fn`; one with none runs. Wrap only the external effect: keep the rest of the tool in its body, and make the body do the same between side effects on each run, since a rerun goes through it again.

```go
send := tacklr.NewTool(tacklr.ToolConfig{
	Name: "send_email",
	Handler: func(args struct {
		To      string `json:"to"`
		Subject string `json:"subject"`
		Body    string `json:"body"`
	}, cc *tacklr.CallContext) (string, error) {
		if !strings.Contains(args.To, "@") {
			return "", tacklr.Correctionf(tacklr.ErrInvalid, "%q is not an email address", args.To)
		}
		id, err := tacklr.SideEffect(cc, "send", tacklr.Retry{Attempts: 3}, func(ctx context.Context, at tacklr.Attempt) (string, error) {
			return mailer.Send(ctx, args.To, args.Subject, args.Body, at.Key)
		})
		if err != nil {
			return "", err
		}
		return "Sent, message " + id, nil
	},
})
```

- **Keys.** The key names the side effect in its call, so give each one its own: a key used twice in one run fails the call. Side effects with keys of their own may run from goroutines at once. A logged outcome no side effect asks for on a rerun is not used.
- **Idempotency key.** `at.Key` is stable across reruns (the session's id, the call's id, a job's key in a job, and the key). Pass it to an API that takes an idempotency key.
- **Credentials.** `at.Credential(ctx, name)` reads the user's credential `name` from the host's `credential.Credentials`, for the root of the session's tree (see [Sessions in production](session.md#credentials)); a credential the user does not have is a `*credential.Expired` naming it. Read it in each attempt, never outside the side effect, so a retry gets the refreshed one.
- **Values.** The value is logged as JSON; one JSON cannot hold fails the call.
- **Errors.** `tacklr.Retry` names what follows an error by its kind (`tacklr.KindOf`): an error that wraps `tacklr.ErrNetwork`, or an attempt that ran out of `Timeout`, runs again after a backoff (`RetryOn`, a second doubling up to 30 seconds by default) until `Attempts` ran; one that wraps `tacklr.ErrFailed` (`FailOn`) fails the whole call at once, whatever the tool returns; any other error, and the last attempt's, is terminal and goes to the tool, which decides. A terminal error is logged, and reaches the tool as a `*tacklr.EffectError` with the error's text and kind, on the first run and every rerun alike. Each failed attempt is logged too, so a rerun goes on with the attempts left. A cancel ends the side effect unlogged: it runs again on the call's next run.
- **Expired credentials.** By default `RetryOn` holds `tacklr.KindAuthExpired` too (with `KindNetwork` and `KindRefused`). An error that wraps `credential.ErrExpired` refreshes the credentials it names (a `*credential.Expired`), or else the ones the attempt read, each once, and runs `fn` again at once, without using up `Attempts`. When they cannot refresh, the side effect ends unlogged, and the call gets no result: the session waits for the credentials until the host renews them, and the call runs again (see [Sessions in production](session.md#credentials)). An expiry that names no credential, from an attempt that read none, has nothing to renew and fails the call (`ErrFailed`). Leave `KindAuthExpired` out of `RetryOn` to never run `fn` again for it; the call still waits.
- **The zero `Retry`** runs `fn` once. Use it for anything that is not safe to repeat.

A tool with no `SideEffect` runs whole again after such a crash.

## Jobs

A job is a long-running side effect a tool's handler queues with `CallContext.Queue`: a build, an export, a crawl. The handler returns at once, and the model goes on with its next reply while the job runs.

```go
build := tacklr.NewTool(tacklr.ToolConfig{
	Name: "build",
	Handler: func(args struct {
		Target string `json:"target"`
	}, cc *tacklr.CallContext) (string, error) {
		job, err := cc.Queue("compile", func(ctx context.Context, jc *tacklr.JobContext) (string, error) {
			obj, err := tacklr.SideEffect(jc, "make", tacklr.Retry{Attempts: 3}, func(ctx context.Context, at tacklr.Attempt) (string, error) {
				return builder.Make(ctx, args.Target, at.Key)
			})
			if err != nil {
				return "", err
			}
			return tacklr.SideEffect(jc, "upload", tacklr.Retry{Attempts: 3}, func(ctx context.Context, at tacklr.Attempt) (string, error) {
				return store.Upload(ctx, obj, at.Key)
			})
		})
		if err != nil {
			return "", err
		}
		return "Build started as " + job.ID + ".", nil
	},
})
```

- **Start.** `Queue` returns the job's id at once, `{session}/{call}/{key}`. The job starts once the call's result is logged, in the same write.
- **End.** The job's output, or its error, is logged as a side effect of its call, and arrives in the session as a message: `Job {id} ({key}) completed:` and the output, or `failed:` and the error. The turn does not complete while jobs run.
- **Keys.** A job's key names it in its call, by the same rule as a side effect's: a key used twice fails the call. Each job gets a `*tacklr.JobContext` of its own, `jc`, whose side effects are the job's: their keys never clash with the handler's.
- **Restarts.** A restart that stopped a job runs its call's handler again from its logged arguments: its side effects return their records, and its result is dropped, since the call's result is logged already. Its `Queue` of the same key gives the job back, which goes on: its finished side effects return their records, and it runs from the first unfinished one. A job that ended just returns its id. So a handler must queue each of its jobs, with the same key, on every run, by the same rule as its side effects: a job whose key the rerun does not queue fails, naming why, and so does each job whose tool the agent no longer has.
- **What a job can do.** `jc` runs side effects and reads the session's id, root and mounts; it has no state, plan or `Queue`, and cannot ask the user: only a call asks, before it runs. `jc.EmitUpdate` sends progress to the clients that listen.
- **Credentials.** A job's side effects refresh credentials as a call's do. A job whose credentials cannot refresh does not end: it waits, `Status.Expired` names them, and the job runs again once the host renews them (`Engine.Renewed`) or a prompt or resume comes, while the turn goes on.
- **Stop.** `list_children` lists the session's jobs and `cancel_child` stops one; `Close`, and `Interrupt` or a `Prompt` with `StopJobs`, stop them all. A stopped job logs nothing more.

## Ask the user

Only the harness pauses a call to ask the user; a tool never does. It asks in two cases: a permission, before a call its middleware asks for (see [Middleware](#middleware)), and a question, when the model calls the built-in `ask_user` tool with a question and, optionally, choices.

The harness checks `ask_user`'s arguments: a blank question, or an empty or repeated choice, is a correction the model gets. Otherwise the call parks. The client gets an `EventAsk` event whose `Ask` holds the call's id and the question, and answers with `Resume`: a `Choice`, the index of one of the choices, or `Text`, an answer of the user's own. The answer is the call's result.

All the asks of one reply are raised at once, and the reply's other calls run meanwhile. `Resume` answers any open ask by its call id, in any order; the round goes on when every call has its result. `Status.Asks` lists the open asks.

## Middleware

Middleware decides what happens to a tool's calls: whether they run, ask the user first, or are denied, and what their result is. It belongs to the tool, not the agent: give each tool the middleware meant for it. A tool with no middleware just runs its handler. Middleware never calls the tool; it tells the harness what to do:

```go
type Middleware struct {
	Before func(ctx context.Context, call tacklr.ToolInvocation) (tacklr.Instruction, error)
	After  func(ctx context.Context, call tacklr.ToolInvocation, output string) (string, error)
}
```

`ToolInvocation` holds the tool's name as the model calls it (`namespace__name` for a namespaced tool), the call's id and JSON arguments, the session's `State` as the call sees it, and whether the session's auto-approve is on.

**Before** runs before the tool. It returns one of three instructions:

| Instruction | Effect |
|---|---|
| `tacklr.Instruction{}` (the zero value) | Run the tool. |
| `tacklr.Ask(reason)` | Park the call and ask the user. The ask's `Permission` holds the tool, the call's title and the reason. |
| `tacklr.Deny(reason)` | Fail the call with the reason, as a correction for the model. The user is not asked. |

Every `Before` of the tool runs, and the strongest instruction wins: deny, then ask, then run. The order of the list does not matter. A `Before` error fails the call; the model gets the error's text. The instruction is logged with the call, so after the user answers, the call runs without `Before` running again.

The user answers a permission ask with `session.AllowOnce`, `AllowAlways`, `RejectOnce` or `RejectAlways`. An allowed call runs once. A rejected call is a correction for the model; the answer's `Text` is a note from the user that the model gets with it. An "always" answer applies to the tool for the rest of the session: after "allow always", an ask runs without asking, but a deny still wins; after "reject always", the call is rejected and no `Before` runs.

**After** runs once the tool returned its output, before the call's result is logged. The `After`s run in list order, each on the previous one's output, and the log holds the last. An `After` can redact or rewrite the output, or return a `tacklr.Correction` to make the result a correction. An error fails the call. A call whose tool did not return an output (denied, asking, failed, or waiting on a job) has no `After`, and an `After` cannot ask the user.

Where middleware goes:

| Tool | Attach with |
|---|---|
| Your own tool | `ToolConfig.Middleware` |
| A tool another package builds | `tool.With(m...)`, which returns a copy with `m` after the tool's own middleware. The tool it copies is unchanged. |

Built-in middleware:

| Middleware | Effect |
|---|---|
| `tacklr.AskPermission` | Ask the user before each call. |
| `tacklr.UnlessAutoApprove(m)` | `m`'s instruction, unless the session's auto-approve is on: then the call runs. |

For an ask with a reason, or a rule of your own, write a `Before`:

```go
noProd := tacklr.Middleware{Before: func(_ context.Context, call tacklr.ToolInvocation) (tacklr.Instruction, error) {
	if strings.Contains(call.Arguments, "prod") {
		return tacklr.Deny("production is off limits"), nil
	}
	return tacklr.Ask("it deploys"), nil
}}
```

The session's auto-approve is off until `CreateSession.AutoApprove` or `Prompt.AutoApprove` turns it on. See [Sessions](session.md).

The harness's own rules come before middleware: a call to a tool that does not exist is a correction, `ask_user` asks its question, and a tool with write access (`ToolWriteAccess`) runs only after the agent has made a plan with `create_plan`. You cannot turn the plan rule off. Specialists skip it.

## Built-in tools

Every agent and specialist of an agent host (`tacklr.AgentHost`) has the built-in tools of the features the agent host turns on. They run in the agent host, and their definitions and system prompt sections come from `protocol/builtins.json`:

| The agent host sets | Tools |
|---|---|
| Always | `create_plan`, `edit_plan`, `list_plan`, `complete_todo`, `ask_user` |
| Always | `list_children`, `cancel_child`, for the session's jobs and specialists |
| `Specialists` the session may spawn | `spawn_specialist` |
| `Knowledge` | `search`, `open`, `related`; `save` with `WriteKinds`; `link` with a `Graph` |
| `Sandbox` | `run_command` |
| `Exa` (`tacklr.NewExa(key)`) | `web_search`, `web_fetch` on [Exa](https://exa.ai); the key stays in the agent host |
| `Skills` | `read_skill` |

`BuiltinsDisabled` on an agent or specialist turns off built-in tools or whole groups (`plan`, `ask`, `children`, `specialists`, `knowledge`, `sandbox`, `web`, `skills`). A tool of the agent host named as a built-in a session has is refused when the agent host starts.

## MCP servers

List servers on your agent host's `MCP`, and name them in the `MCP` of each agent that connects them:

```go
host.MCP = []tacklr.HostedMCP{{
	Server: session.MCPServer{Name: "github", Type: session.MCPHTTP, URL: "https://mcp.example.com/github"},
	Retry:  &tacklr.Retry{Attempts: 3},
}}
host.Agents[0].MCP = []string{"github"}
```

The engine connects them, not the agent host. Each server's tools are namespaced by its name (`github__create_issue`), and each call is one side effect that runs again as `Retry` says (nil: once). A server connects when the session's harness is built. Your backend can also name servers for a session, in `CreateSession.MCPServers` or `Prompt.MCPServers`.

A session's server holds no secret; an agent host's server's static `Headers` are secrets, which stay in the registration. Name the header that gets a user token in `Credential` (`Authorization` gets `Bearer <token>`). When the harness connects, it reads the credential `mcp:<server>` (`session.MCPCredential`) from the host's `credential.Credentials` for the root of the session's tree, and puts its token there; a server whose credential cannot be read is not connected, and one the user does not have makes the session wait for `mcp:<server>`. A session's server with a `Credential` and no engine `Credentials` is refused with `tacklr.ErrInvalid` by the request; an agent host's server makes the session wait for its credential. The session's log holds the servers as they are, and the harness keeps the connection for the session's life, and connects again when a prompt changes the servers. A server that is not valid fails the request with `tacklr.ErrInvalid`. Servers are remote only: each has an http(s) `URL`, over streamable HTTP (`session.MCPHTTP`, the default) or SSE (`session.MCPSSE`).

## Skills

A skill is a directory with a `SKILL.md` file of instructions for one task. The model sees each skill's name and description, and reads the full instructions with `read_skill` when it needs them.

Set `tacklr.AgentHost.Skills` to a `skills.Provider`: `skills.Dir{Root: dir}` reads skills from a local directory, or implement `List` and `Read` for your own store. The system prompt lists only each skill's name and description; `read_skill` reads the instructions through the provider when the agent asks.

## Test a tool

A tool's constructor takes its clients, so a test passes a test client into the same constructor and runs the tool through a real harness. `CallContext` is a concrete type that the harness makes for each call; you do not mock it.
