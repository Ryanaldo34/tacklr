// Package harness is the engine's side of a session: Harness runs one
// session's steps (a model request through its model.Model, a tool call
// in its agent host or on an MCP server, a commit into the window) on
// the session's State, and owns the window and plan, the State's row
// encoding, and the calls the engine makes to an agent host's tools,
// middleware and host hooks over its registration (Registered).
package harness
