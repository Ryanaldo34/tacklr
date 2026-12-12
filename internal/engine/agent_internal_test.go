package engine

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

	"github.com/ryanaldo34/tacklr/internal/credstest"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/model/openai"
	"github.com/ryanaldo34/tacklr/internal/sandbox"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// registration is a registration of an agent host whose agent, support,
// runs on m with the system prompt prompt, its model profile's window
// window (zero: the model's), and connects servers.
func registration(m model.Model, window int, prompt string, servers ...session.MCPServer) *registered {
	man := agenthost.Manifest{
		AgentHost: agenthost.Info{Name: "acme", Version: "1"},
		Models:    []agenthost.Model{{Name: "main", Provider: "main", Model: "gpt-4o", Window: window}},
		Agents:    []agenthost.Agent{{Name: "support", Model: "main", Prompt: []agenthost.Section{{Name: "role", Text: prompt}}}},
	}
	for _, srv := range servers {
		man.MCP = append(man.MCP, agenthost.MCP{Server: agenthost.MCPServer{Name: srv.Name, Type: srv.Type, URL: srv.URL, Credential: srv.Credential}})
		man.Agents[0].MCP = append(man.Agents[0].MCP, srv.Name)
	}
	return &registered{Registration: &registry.Registration{Manifest: man}, Models: map[string]model.Model{"main": m}}
}

// TestRegistered_aSessionItsAgentHostCannotRunIsRefused: a session of an
// agent or a specialist the agent host does not have is not found, naming
// the agent host; one whose model profile has no window, on a model that
// reports none, or whose own MCP server shares a name with its agent
// host's, is invalid; a profile with no window on a model that reports one
// runs.
func TestRegistered_aSessionItsAgentHostCannotRunIsRefused(t *testing.T) {
	t.Parallel()
	known, unknown := openai.New(nil).WithModel("o3"), openai.New(nil).WithModel("custom")
	build := func(r *registered, turn turn) error {
		h, err := r.harness(t.Context(), turn)
		if err == nil {
			h.close()
		}
		return err
	}

	runs := build(registration(known, 0, ""), turn{ID: "s"})
	agent := build(registration(known, 0, ""), turn{ID: "s", Agent: "billing"})
	specialist := build(registration(known, 0, ""), turn{ID: "s", Specialist: "gone"})
	window := build(registration(unknown, 0, ""), turn{ID: "s"})
	server := session.MCPServer{Name: "svc", Type: session.MCPHTTP, URL: "http://127.0.0.1:1/mcp"}
	twice := build(registration(known, 0, "", server), turn{ID: "s", MCP: []session.MCPServer{server}})

	if runs != nil || !errors.Is(window, fault.ErrInvalid) || !strings.Contains(window.Error(), `model profile "main" has no window`) {
		t.Fatalf("a model that reports its window %v, one that does not %v; want it built, then invalid", runs, window)
	}
	if !errors.Is(twice, fault.ErrInvalid) {
		t.Fatalf("a session server named as its agent host's %v, want invalid", twice)
	}
	if !errors.Is(agent, fault.ErrNotFound) || !strings.Contains(agent.Error(), "agent billing is not in agent host acme 1") || !errors.Is(specialist, fault.ErrNotFound) {
		t.Fatalf("an unknown agent %v, an unknown specialist %v; want both not found", agent, specialist)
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
	r := registration(model, 8192, "be brief", session.MCPServer{Name: "svc", Type: session.MCPHTTP, URL: hs.URL})
	var ran string
	for range 2 {
		h, err := r.harness(t.Context(), turn{ID: "prefix"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.close)
		st := prompt(t, h, state{}, "go")
		if _, _, _, err := h.infer(t.Context(), st, newStream(t).out); err != nil {
			t.Fatal(err)
		}
		ran = result(t, h, st, message.ToolCall{ID: "m1", Name: "alpha", Namespace: "svc", Arguments: "{}"})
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
// does not have, or that has no Credentials, fails with that credential
// expired, so a later build has the same tools, and one the server
// refuses fails with its refusal.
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
	r := registration(model, 8192, "", session.MCPServer{Name: "kb", Type: session.MCPHTTP, URL: hs.URL, Credential: "Authorization"})
	build := func(creds sandbox.Credentials) (*harness, error) {
		return r.harness(t.Context(), turn{ID: "s", Credentials: creds})
	}

	h, err := build(credstest.New(agenthost.Credential{Name: session.MCPCredential("kb"), Token: "kb-secret"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.close)
	found := text(ran(t, h, state{}, callIn{Tool: message.ToolCall{ID: "k1", Name: "search", Namespace: "kb", Arguments: "{}"}}))
	_, missing := build(credstest.New())
	_, none := build(nil)
	_, refused := build(credstest.New(agenthost.Credential{Name: session.MCPCredential("kb"), Token: "wrong"}))

	expired := &fault.Expired{Credentials: []string{"mcp:kb"}}
	if found != "found" || !reflect.DeepEqual(missing, expired) || !reflect.DeepEqual(none, expired) || refused == nil {
		t.Fatalf("found %q, without the credential %v, without credentials %v, refused %v; want found, then mcp:kb expired twice, then the server's refusal", found, missing, none, refused)
	}
}

// TestRegistered_aHostedMCPServerConnectsWithItsSecretHeaders: an MCP
// server of the agent host connects with the static headers of its
// secrets.
func TestRegistered_aHostedMCPServerConnectsWithItsSecretHeaders(t *testing.T) {
	t.Parallel()
	// Arrange
	srv := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "kb", Version: "v0.0.1"}, nil)
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: "search"}, func(context.Context, *mcpsdk.CallToolRequest, struct{}) (*mcpsdk.CallToolResult, struct{}, error) {
		return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "found"}}}, struct{}{}, nil
	})
	handler := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return srv }, nil)
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Tenant") != "acme" {
			http.Error(w, "unknown tenant", http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(hs.Close)
	model, _ := scripted(t)
	r := registration(model, 8192, "", session.MCPServer{Name: "kb", Type: session.MCPHTTP, URL: hs.URL})
	r.Secrets = agenthost.Secrets{MCP: map[string]agenthost.MCPSecrets{"kb": {Headers: map[string]string{"X-Tenant": "acme"}}}}
	h, err := r.harness(t.Context(), turn{ID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.close)

	// Act
	out, _, err := ranOn(t.Context(), h, recording(t), state{}, callIn{Tool: message.ToolCall{ID: "k1", Name: "search", Namespace: "kb", Arguments: "{}"}}, func(session.Event) {})

	// Assert
	if err != nil || text(out) != "found" {
		t.Fatalf("search %q %v; want what the server found", text(out), err)
	}
}

// TestWithToken_putsTheTokenWhereItsCredentialSays: a server
// gets the token in the header its credential names, as a bearer token in
// Authorization; the server it came from is kept.
func TestWithToken_putsTheTokenWhereItsCredentialSays(t *testing.T) {
	t.Parallel()
	// Arrange
	bearer := session.MCPServer{Name: "kb", Type: session.MCPHTTP, URL: "https://kb.test", Headers: []session.MCPHeader{{Name: "X-Mode", Value: "x"}}, Credential: "authorization"}
	keyed := session.MCPServer{Name: "kb", Type: session.MCPSSE, URL: "https://kb.test", Credential: "X-Api-Key"}

	// Act
	gotBearer, gotKeyed := withToken(bearer, "t"), withToken(keyed, "t")

	// Assert
	if !slices.Equal(gotBearer.Headers, []session.MCPHeader{{Name: "X-Mode", Value: "x"}, {Name: "authorization", Value: "Bearer t"}}) || len(bearer.Headers) != 1 {
		t.Errorf("bearer headers = %+v, the original's %+v; want the token added to a copy", gotBearer.Headers, bearer.Headers)
	}
	if !slices.Equal(gotKeyed.Headers, []session.MCPHeader{{Name: "X-Api-Key", Value: "t"}}) {
		t.Errorf("keyed headers = %+v", gotKeyed.Headers)
	}
}
