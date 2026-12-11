package tacklr

import (
	"cmp"
	"context"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/harness"
	"github.com/ryanaldo34/tacklr/internal/mcp"
	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/message"
)

// Linking is the engine side of a test's link: the model the agent
// host's profile main runs on (nil: one that answers "done"), the
// engine's brain (nil: none), and the session the harness runs.
type Linking struct {
	Model model.Model
	Brain *brain.Engine
	Turn  harness.Turn
}

// Linked serves b over a link to an engine until the test ends, as Serve
// does, and is the harness of l's session as the engine builds it from
// b's registration. b's name is acme unless it has one; its models,
// unless it has its own, are main, an openai profile of an 8192-token
// window; its agents, unless it has its own, are support on main with
// b's tools and no built-in.
func Linked(t *testing.T, b AgentHost, l Linking) *harness.Harness {
	t.Helper()
	b.Name = cmp.Or(b.Name, "acme")
	if len(b.Models) == 0 {
		b.Models = []ModelProfile{{Name: "main", Kind: "openai", APIKey: "sk-test", Model: "gpt-4o", Window: 8192}}
	}
	if len(b.Agents) == 0 {
		b.Agents = []HostedAgent{{Name: "support", Default: true, Model: "main", BuiltinsDisabled: []string{"plan", "ask", "children"}}}
		for _, tool := range b.Tools {
			b.Agents[0].Tools = append(b.Agents[0].Tools, tool.qualifiedName())
		}
	}
	e := startEngine(t, registry.Config{})
	ctx, cancel := context.WithCancel(context.Background())
	current, refused := context.WithCancelCause(t.Context())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		refused(Serve(ctx, Link{URL: e.url.String(), TLS: e.client, Backoff: time.Millisecond}, b))
	}()
	t.Cleanup(func() {
		cancel()
		<-ended
	})
	reg, err := e.registry.Current(current)
	if err != nil {
		t.Fatal(context.Cause(current))
	}
	if l.Model == nil {
		l.Model = openaitest.HTTPModel(t, func(_ context.Context, _ []*message.Message, _ []string, ch chan<- openaitest.Chunk) {
			ch <- openaitest.Text("done")
		})
	}
	r := &harness.Registered{Registration: reg, Models: map[string]model.Model{"main": l.Model}, Brain: l.Brain, MCP: mcp.Client{}}
	h, err := r.Harness(t.Context(), l.Turn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return h
}
