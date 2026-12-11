// Package tacklr is the Go SDK of an agent host: an agent host defines its
// models, tools, agents and specialists, knowledge and sandbox (AgentHost),
// and serves them to an engine over an mTLS link (Serve); the engine runs
// every session and calls back into the agent host for each tool call
// (CallContext, JobContext, SideEffect), its middleware and its host
// hooks. Client is the engine's host API for an app. The package links no
// engine code: the engine's packages live under internal and only the
// engine's executable wires them. Other packages:
//   - message holds the conversation data (Message, ContentPart, ToolCall).
//   - session is what the SDK and the engine share: session ids, Event,
//     the failure kinds, mount recipes and MCP server configuration.
//   - credential is the users' credentials an agent host keeps.
//   - vfs owns virtual filesystem mounts; vfs/mount holds the mount
//     bindings a client sends.
//   - skills lists and reads an agent host's skills.
//   - telemetry is the shared spans, metrics and logs.
//
// New APIs must not add server transport, wire protocol, persistence
// backend, or provider-client details here.
package tacklr
