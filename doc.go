// Package tacklr is the Go SDK of tacklr: it builds agent hosts, the
// programs that serve an engine their agents and run their tools, and
// apps that drive the engine's sessions (Client). The engine is its own
// executable; this package links none of its code.
//
// An agent host defines its model profiles, tools, agents and
// specialists, and serves them to its engine over mTLS. The engine runs
// every session and calls back into the agent host for each call of its
// tools, their middleware and its host hooks:
//
//	lookup := tacklr.NewTool(tacklr.ToolConfig{
//		Name:        "lookup_order",
//		Description: "Look up an order by its id.",
//		Handler: func(args struct{ ID string `json:"id"` }) (string, error) {
//			return orders[args.ID], nil
//		},
//	})
//	err := tacklr.Serve(ctx, tacklr.Link{URL: "https://engine:7443", TLS: tlsConfig}, tacklr.AgentHost{
//		Name:   "shop",
//		Models: []tacklr.ModelProfile{{Name: "main", Kind: "anthropic", Model: "claude-opus-5-5", APIKey: key}},
//		Tools:  []*tacklr.Tool{lookup},
//		Agents: []tacklr.HostedAgent{{Name: "support", Model: "main", Tools: []string{lookup.Name()}}},
//	})
//
// A tool's handler gets a *CallContext for the session's state, plan,
// children and knowledge; SideEffect runs its external effects once
// however often the call runs again, and CallContext.Queue runs a job in
// the background.
//
// An app creates sessions, prompts them and follows their events through
// the engine's host API:
//
//	c := tacklr.NewClient("https://engine:8443", tlsConfig)
//	id, err := c.Create(ctx, session.Create{ID: "s1"})
//	sock, err := c.Subscribe(ctx, id, 0)
//	err = sock.Prompt(ctx, session.Prompt{Text: "Where is order A100?"})
//	for ev := range sock.Events() {
//		...
//	}
//
// Other packages:
//   - session is the data an app and the engine exchange: Create,
//     Prompt, Resume, Event, Status and the rejections.
//   - message is the conversation data (Message, ToolCall).
//   - credential is the users' credentials an agent host keeps
//     (AgentHost.Credentials).
//   - skills lists and reads an agent host's skills (AgentHost.Skills).
//   - vfs/mount holds the mounts a prompt binds to the session's sandbox
//     workspace.
//   - telemetry/export wires the spans, metrics and logs to an
//     OpenTelemetry collector.
package tacklr
