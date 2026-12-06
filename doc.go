// Package tacklr is the harness: Harness runs one session's steps (a
// model request through its model.Model, a tool call on its ToolRunner
// with its CallContext, a commit into the window) on the session's State,
// and the root package owns tool registration, the window and plan, the
// State's row encoding, and the brain and MCP tools. Other packages:
//   - model is the contract with a model provider (Model, Request, Reply).
//   - message holds the conversation data (Message, ContentPart, ToolCall).
//   - session is what the packages share: session ids, Event, the failure
//     kinds, mount recipes and MCP server configuration; engine runs
//     sessions and decides each of their steps.
//   - ledger is the durable record of sessions; ledger/memory and
//     ledger/postgres are its stores.
//   - brain owns knowledge retrieval; brain/postgres and brain/helixgraph
//     are the store and graph adapters.
//   - vfs owns virtual filesystem mounts and the backend constructors;
//     vfs/mount holds the mount bindings a client sends and the host's
//     Credentials interface.
//   - anthropic and openai are the model clients (Claude, and OpenAI-compatible
//     endpoints); web and sandbox hold optional host tools.
//   - mcp owns MCP connection configuration.
//
// New APIs should use the canonical domain packages and must not add server
// transport, wire protocol, persistence backend, or provider-client details
// here.
package tacklr
