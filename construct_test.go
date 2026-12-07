package tacklr_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/mcp"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai"
	"github.com/ryanaldo34/tacklr/session"
)

// TestNewAgent_refusesAnInvalidConfiguration: each broken option fails
// construction with an error that names it, a turn of an unknown
// specialist is invalid, and a valid configuration without a window
// takes the model's window.
func TestNewAgent_refusesAnInvalidConfiguration(t *testing.T) {
	t.Parallel()
	model := openai.New(nil).WithModel("gpt-4o")
	noNamespace, err := brain.NewEngine(brain.NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	remote := func(name, url string) session.MCPServer {
		return session.MCPServer{Name: name, Type: session.MCPHTTP, URL: url}
	}
	cases := map[string]struct {
		opts tacklr.AgentOptions
		want string
	}{
		"no model":                           {tacklr.AgentOptions{}, "Model is required"},
		"a model that reports no window":     {tacklr.AgentOptions{Model: model}, "context window"},
		"a retry of no MCP server":           {tacklr.AgentOptions{Model: model, MCPRetry: map[string]tacklr.Retry{"kb": {}}}, `MCPRetry: "kb" is none of MCPConfigs' servers`},
		"a brain without a search namespace": {tacklr.AgentOptions{Model: model, Brain: noNamespace}, "SearchNamespace is required"},
		"an invalid MCP transport":           {tacklr.AgentOptions{Model: model, MCP: mcp.Client{}, MCPConfigs: []session.MCPServer{{Name: "stdio"}}}, "stdio"},
		"MCP servers without a client":       {tacklr.AgentOptions{Model: model, MCPConfigs: []session.MCPServer{remote("remote", "https://example.test")}}, "MCP is required"},
		"a duplicate MCP server": {tacklr.AgentOptions{Model: model, MCP: mcp.Client{}, MCPConfigs: []session.MCPServer{
			remote("remote", "https://example.test/a"), remote("remote", "https://example.test/b"),
		}}, "duplicate MCP server"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if tc.opts.Model != nil && !strings.Contains(name, "reports no window") {
				tc.opts.MaxWindowSize = 8192
			}

			_, err := tacklr.NewAgent(t.Context(), tc.opts)

			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("construct = %v, want an error naming %q", err, tc.want)
			}
		})
	}
	a, err := tacklr.NewAgent(t.Context(), tacklr.AgentOptions{Model: openai.New(nil).WithModel("o3")})
	if err != nil {
		t.Fatalf("an agent on a model that reports its window = %v, want it built", err)
	}
	if _, err := a.Harness(t.Context(), tacklr.Turn{Specialist: "gone"}); !errors.Is(err, tacklr.ErrInvalid) {
		t.Fatalf("a turn of an unknown specialist = %v, want invalid", err)
	}
}

// TestHarness_twoBuildsSendTheSameRequestPrefix: two harnesses built
// from the same inputs, as on two workers, send the model the same tools
// in the same order and the same system prompt, so the provider's prompt
// cache holds across a rebuild. The tools are the MCP server's in name
// order, and the prompt is the agent's. An MCP tool runs on its server.
func TestHarness_twoBuildsSendTheSameRequestPrefix(t *testing.T) {
	t.Parallel()
	srv := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "svc", Version: "v0.0.1"}, nil)
	for _, name := range []string{"zeta", "alpha"} {
		mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: name, Description: name},
			func(context.Context, *mcpsdk.CallToolRequest, struct{}) (*mcpsdk.CallToolResult, struct{}, error) {
				return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: name + " ran"}}}, struct{}{}, nil
			})
	}
	hs := httptest.NewServer(mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return srv }, nil))
	t.Cleanup(hs.Close)
	model, provider := scripted(t)
	opts := tacklr.AgentOptions{
		Model: model, MaxWindowSize: 8192, SystemPrompt: "be brief",
		MCP: mcp.Client{},
		MCPConfigs: []session.MCPServer{
			{Name: "svc", Type: session.MCPHTTP, URL: hs.URL},
		},
	}
	var ran string
	for range 2 {
		h := harness(t, opts, tacklr.Turn{ID: "prefix"})
		st := prompt(t, h, tacklr.State{}, "go")
		if _, _, _, err := h.Infer(t.Context(), st, newStream(t).out); err != nil {
			t.Fatal(err)
		}
		ran = result(t, h.ToolRunner, st, message.ToolCall{ID: "m1", Name: "alpha", Namespace: "svc", Arguments: "{}"})
	}

	sent := provider.sent()
	one, two := sent[0], sent[1]
	if !slices.Equal(one.tools, two.tools) || one.msgs[0].Content != two.msgs[0].Content {
		t.Fatal("two builds from the same inputs sent different request prefixes")
	}
	mcpTools := slices.DeleteFunc(slices.Clone(one.tools), func(n string) bool { return !strings.Contains(n, "__") })
	if !slices.Equal(mcpTools, []string{"svc__alpha", "svc__zeta"}) {
		t.Fatalf("MCP tools = %v, want the reachable server's tools in name order", mcpTools)
	}
	if system := one.msgs[0].Content; system != "be brief" {
		t.Fatalf("system prompt = %q, want the agent's", system)
	}
	if !strings.Contains(ran, "alpha ran") {
		t.Fatalf("MCP tool = %q, want its server's answer", ran)
	}
}

// TestHarness_anMCPServerConnectsWithItsCredential: an MCP server with a
// Credential connects with the token the host's Credentials gives for
// the root session; the harness of a session whose credential the host
// does not have fails with that credential expired, so a later build has
// the same tools; a host with no Credentials is refused as invalid, and
// one the server refuses fails with its refusal.
func TestHarness_anMCPServerConnectsWithItsCredential(t *testing.T) {
	t.Parallel()
	// Arrange
	srv := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "kb", Version: "v0.0.1"}, nil)
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: "search"}, func(context.Context, *mcpsdk.CallToolRequest, struct{}) (*mcpsdk.CallToolResult, struct{}, error) {
		return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "found"}}}, struct{}{}, nil
	})
	handler := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return srv }, nil)
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer kb-secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(hs.Close)
	model, _ := scripted(t)
	opts := tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, MCP: mcp.Client{}, MCPConfigs: []session.MCPServer{{Name: "kb", Type: session.MCPHTTP, URL: hs.URL, Credential: "Authorization"}}}
	a, err := tacklr.NewAgent(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	build := func(creds credential.Credentials) (*tacklr.Harness, error) {
		return a.Harness(t.Context(), tacklr.Turn{ID: "s", Credentials: creds})
	}

	h, err := build(testcreds.New(credential.Credential{Name: session.MCPCredential("kb"), Token: "kb-secret"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	found := text(run(t, h.ToolRunner, tacklr.State{}, tacklr.CallIn{Tool: message.ToolCall{ID: "k1", Name: "search", Namespace: "kb", Arguments: "{}"}}))
	_, missing := build(testcreds.New())
	_, none := build(nil)
	_, refused := build(testcreds.New(credential.Credential{Name: session.MCPCredential("kb"), Token: "wrong"}))

	if found != "found" || !reflect.DeepEqual(missing, &credential.Expired{Credentials: []string{"mcp:kb"}}) || !errors.Is(none, tacklr.ErrInvalid) || refused == nil {
		t.Fatalf("found %q, without the credential %v, without credentials %v, refused %v; want found, then mcp:kb expired, then invalid, then the server's refusal", found, missing, none, refused)
	}
}
