# Models

An agent's model is a `model.Model` (package `github.com/ryanaldo34/tacklr/model`). Tacklr has two:

| Package | Talks to |
|---|---|
| `anthropic` | Claude models on any Anthropic Messages API: the Claude API, Microsoft Foundry, and gateways |
| `openai` | OpenAI, and any endpoint that serves the OpenAI Responses API: Azure OpenAI, OpenRouter, xAI, local servers |

Both are plain `net/http` clients. Each request carries its own prompt, so one model value is safe to share across sessions. A specialist can use a different model from the main agent (`HostedSpecialist.Model`).

## Claude

```go
model := anthropic.New(httpClient).
	WithAPIKey(os.Getenv("ANTHROPIC_API_KEY")).
	WithModel("claude-opus-5-5").
	WithEffort("high")
```

`New(nil)` uses the settings of `http.DefaultClient`. Every request carries the trace context of its turn.

| Option | Default | Effect |
|---|---|---|
| `WithAPIKey` | none (required) | The API key. |
| `WithModel` | none (required) | The model id, such as `claude-opus-5-5`, `claude-sonnet-5-5`, or `claude-haiku-5-5`. |
| `WithEffort` | the model's default | `low`, `medium`, `high`, `xhigh`, or `max`. Higher effort means more thinking and more tokens. The default differs by model: `claude-opus-5-5` defaults to `medium`. |
| `WithMaxTokens` | 64,000 | The limit on each response. |
| `WithURL` | `https://api.anthropic.com/v1` | The base URL of a Messages API: a gateway, or Microsoft Foundry (below). A model id with a gateway prefix (`vendor/claude-opus-5-5`) works. |
| `WithContextWindow` | from the model id | The context window in tokens, for a model id the client does not know, such as a deployment name. |

What the client does for you:

- **Thinking.** Current models think before they answer. The client asks for summarized thinking, which streams to clients as `EventReasoning`, and sends each thinking block back unchanged on later requests. Models older than adaptive thinking (Claude 4.5 and earlier) get no thinking settings.
- **Prompt caching.** The tools and the system prompt, and the plan, are cache breakpoints, and automatic caching covers the rest of the conversation. The next request of a session reads its prefix from the cache.
- **Token counting.** `CountTokens` uses the `count_tokens` endpoint.
- **Input.** Claude models accept text, JPEG, PNG, GIF, and WebP images, and PDF documents.
- **Context window.** 1M tokens for current models, and 200K for Claude 4.5 models and earlier.

### Platforms

| Platform | Use |
|---|---|
| Claude API | The default. |
| Microsoft Foundry | `WithURL("https://<resource>.services.ai.azure.com/anthropic/v1")`, the resource's API key, and the deployment name as the model. Set `WithContextWindow` when the deployment name does not start with `claude-`. Entra ID tokens are not supported. |
| Amazon Bedrock, Google Vertex AI | Not supported. They serve Claude through their own request formats and authentication (AWS SigV4, Google OAuth), and their OpenAI-compatible endpoints do not serve Claude. |

## OpenAI and compatible endpoints

```go
model := openai.New(httpClient).
	WithAPIKey(os.Getenv("OPENAI_API_KEY")).
	WithModel("gpt-5-mini")
```

| Option | Default | Effect |
|---|---|---|
| `WithAPIKey` | none (required) | The API key, sent as a bearer token. |
| `WithModel` | none (required) | The model or deployment id. |
| `WithURL` | `https://api.openai.com/v1` | The base URL of any Responses API endpoint. |
| `WithReasoningLevel` | none | The reasoning effort (`low`, `medium`, `high`). It also turns on reasoning summaries, so reasoning streams to clients. |
| `WithReasoningSummary` | none | The reasoning summary: `auto`, `concise`, or `detailed`. |

`openai.NewOpenRouter(httpClient)` is the client set up for OpenRouter.

The client speaks the Responses API only (`/responses`). An endpoint that serves only Chat Completions (`/chat/completions`) does not work with it.

- **Token counting.** `CountTokens` uses `POST /responses/input_tokens`. An endpoint without it, such as Azure OpenAI or a local server, makes Tacklr size requests from the usage that each response reports. See [Context window](context.md#size-of-a-request).
- **Prompt caching.** The client sends the session id as the prompt cache key. On xAI it also sends it as the conversation id.
- **Reasoning.** Encrypted reasoning items go back to the provider on later requests, so the client needs no provider-side storage.
- **Input.** The model id decides which images and files the model accepts. An unknown model accepts text only.

## Errors

Both clients map provider failures to the same errors, so the runtime and your clients handle every model the same way:

| Error | Means | What happens |
|---|---|---|
| wraps `model.ErrNetwork` | A transport failure, a timeout, a rate limit, an overload, or a 5xx | The request runs again (`ModelRetry`). |
| `model.ErrContextLength` | The request is larger than the context window | The turn collapses the window and asks again, once. |
| `model.ErrModelRefused` | The model refused to answer | The request runs again (`ModelRetry`), since a content filter often clears; the last refusal fails the turn with failure kind `refused` (`session.FailRefused`). |
| `model.ErrMaxTokens` | The response reached its token limit | The turn fails with failure kind `max_tokens`. |
| any other error | Any other HTTP error; its message names the status and error code | The turn fails. |

`AgentOptions.ModelRetry` is how a request, and a count of its tokens, runs again: a `tacklr.Retry`, as a tool's side effects use (see [Side effects](tools.md#side-effects)). By default it makes 3 attempts, on `tacklr.KindNetwork`, `tacklr.KindRefused` and `tacklr.KindAuthExpired` (the one default of every `Retry`), waiting a second and then doubling up to 30 seconds. `tacklr.Retry{Attempts: 1}` makes one. Each attempt is a chat span of its own.

## Write your own model

Implement `model.Model`. The `model` package imports nothing of the harness, so a client depends only on it and `message`:

```go
type Model interface {
	Invoke(ctx context.Context, req model.Request, emit func(model.Delta)) (model.Reply, error)
	CountTokens(ctx context.Context, req model.Request) (int, error)
	MaxContextWindow() (int, error)
	SupportsMIME(mimeType string) bool
	Identity() model.Identity
}
```

`model.Request` holds the messages, the tools (each a `model.ToolDef`: its name as the model calls it, description, JSON Schema and whether it is strict), the system prompt, a cache key (the session id), and `CachePrefix`: the number of leading messages that stay the same from request to request (the goal and the plan document), so a provider with cache breakpoints marks `Messages[CachePrefix-1]`. The model holds no state for a request, so it must be safe to share.

`Invoke` sends one streaming request and returns once the response ends:

- Call `emit` with each piece of text or reasoning as it streams: a `Delta` with `Kind` `DeltaText` or `DeltaReasoning`, the item's `MessageID`, and the new `Content`.
- Return a `Reply` with each complete item as a message: text as a `RoleAssistant` message, reasoning as a `RoleReasoning` message, and each tool call as a `RoleAssistant` message with the call in `ToolCalls`. Put the provider's replay data for a reasoning item in `EncryptedContent`; you get it back on the message in later requests. Put the token usage in `Usage`; `Usage.Input` is everything the request sent, cached tokens included.
- Return any failure as the error, a request the client cannot send included, and the context's error once it ends.

Put the messages in the order the model wrote them. The harness keeps that order in the window.

The other methods:

- `CountTokens` counts what `Invoke` would send, with the provider's API. A provider that cannot count returns an error that wraps `model.ErrCannotCount`. Do not count with a local tokenizer.
- `MaxContextWindow` returns the window in tokens, or an error for a model it does not know.
- `SupportsMIME` reports whether the model accepts a type of user input. Empty and `text/*` types are always true.
- `Identity` names the provider and the model for the model spans.

Map failures to the errors in the table above. Wrap transport failures with `model.Network(err)`.

To test a model, point it at an `httptest` server that speaks the provider's API. The tests of `anthropic` and `openai` show the pattern.
