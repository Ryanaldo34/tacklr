# Models

An agent's model is a `model.Model` (package `github.com/ryanaldo34/tacklr/model`). Tacklr has two:

| Package | Talks to |
|---|---|
| `anthropic` | Claude models on any Anthropic Messages API: the Claude API, Microsoft Foundry, and gateways |
| `openai` | OpenAI, and any endpoint that serves the OpenAI Responses API: Azure OpenAI, OpenRouter, xAI, local servers |

Both are plain `net/http` clients. Each request carries its own prompt, so one model value is safe to share across sessions.

## Model profiles

The engine builds the model clients from your agent host's `Models`. A `tacklr.ModelProfile` names a profile that agents and specialists run on (`HostedAgent.Model`, `HostedSpecialist.Model`):

```go
host.Models = []tacklr.ModelProfile{
	{Name: "main", Kind: "anthropic", APIKey: os.Getenv("ANTHROPIC_API_KEY"), Model: "claude-opus-5-5"},
	{Name: "fast", Kind: "openai", APIKey: os.Getenv("OPENAI_API_KEY"), Model: "gpt-5-mini", Window: 400_000},
}
```

| Field | Effect |
|---|---|
| `Name` | The profile's name. |
| `Kind` | `anthropic` or `openai`. |
| `Endpoint` | The client's base URL (`WithURL`). Empty is the provider's default. |
| `APIKey` | The key. It is a secret: it stays in the registration, in memory. |
| `Model` | The provider's model id. |
| `Window` | The context window in tokens. Zero is the model's `MaxContextWindow`; a model that reports none fails the turn with `tacklr.ErrInvalid`. |
| `MaxTokens` | Anthropic: the limit on each response (`WithMaxTokens`). Zero is 64,000. |
| `Effort` | Anthropic: `low`, `medium`, `high`, `xhigh` or `max` (`WithEffort`). Empty is the model's default. |
| `ReasoningLevel` | OpenAI: the reasoning effort, `low`, `medium` or `high` (`WithReasoningLevel`). Empty sends none. |
| `ReasoningSummary` | OpenAI: `auto`, `concise` or `detailed` (`WithReasoningSummary`). Empty is `auto` when `ReasoningLevel` is set. |
| `ProviderOnly` | OpenAI: the OpenRouter provider slugs routing is pinned to, with fallbacks off (`WithProviderOnly`). |
| `Retry` | How a request, and a count of its tokens, runs again (a `tacklr.Retry`). Nil is the default (see [Errors](#errors)). |

A setting of the other provider's kind, or a value it does not take, fails the agent host before it registers. The engine keeps a client across registrations whose profile is byte-equal, and builds it again when it changes. The engine builds only these two clients; for any other model, serve it on an OpenAI-compatible Responses API endpoint and give it a profile of kind `openai` at that `Endpoint`.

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
| Microsoft Foundry | `WithURL("https://<resource>.services.ai.azure.com/anthropic/v1")`, the resource's API key, and the deployment name as the model. Set the profile's `Window` when the deployment name does not start with `claude-`. Entra ID tokens are not supported. |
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
| wraps `model.ErrNetwork` | A transport failure, a timeout, a rate limit, an overload, or a 5xx | The request runs again. |
| `model.ErrContextLength` | The request is larger than the context window | The turn collapses the window and asks again, once. |
| `model.ErrModelRefused` | The model refused to answer | The request runs again, since a content filter often clears; the last refusal fails the turn with failure kind `refused` (`session.FailRefused`). |
| `model.ErrMaxTokens` | The response reached its token limit | The turn fails with failure kind `max_tokens`. |
| any other error | Any other HTTP error; its message names the status and error code | The turn fails. |

A request, and a count of its tokens, runs again as the profile's `Retry`, by default a `tacklr.Retry` with its defaults, as a tool's side effects use (see [Side effects](tools.md#side-effects)): 3 attempts, on `tacklr.KindNetwork`, `tacklr.KindRefused` and `tacklr.KindAuthExpired` (the one default of every `Retry`), waiting a second and then doubling up to 30 seconds. Each attempt is a chat span of its own.
