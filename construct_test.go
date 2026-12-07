package tacklr_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/mcp"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/skills"
	"github.com/ryanaldo34/tacklr/vfs/mount"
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
	broken := t.TempDir()
	if err := os.Mkdir(filepath.Join(broken, "empty"), 0o755); err != nil {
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
		"middleware of no MCP server":        {tacklr.AgentOptions{Model: model, MCPMiddleware: map[string][]tacklr.Middleware{"kb": nil}}, `"kb" is none of MCPConfigs' servers`},
		"a retry of no MCP server":           {tacklr.AgentOptions{Model: model, MCPRetry: map[string]tacklr.Retry{"kb": {}}}, `MCPRetry: "kb" is none of MCPConfigs' servers`},
		"a nil tool":                         {tacklr.AgentOptions{Model: model, Tools: []*tacklr.Tool{nil}}, "Tools[0] is nil"},
		"a brain without a search namespace": {tacklr.AgentOptions{Model: model, Brain: noNamespace}, "SearchNamespace is required"},
		"an invalid MCP transport":           {tacklr.AgentOptions{Model: model, MCP: mcp.Client{}, MCPConfigs: []session.MCPServer{{Name: "stdio"}}}, "stdio"},
		"MCP servers without a client":       {tacklr.AgentOptions{Model: model, MCPConfigs: []session.MCPServer{remote("remote", "https://example.test")}}, "MCP is required"},
		"a duplicate MCP server": {tacklr.AgentOptions{Model: model, MCP: mcp.Client{}, MCPConfigs: []session.MCPServer{
			remote("remote", "https://example.test/a"), remote("remote", "https://example.test/b"),
		}}, "duplicate MCP server"},
		"a nil specialist":             {tacklr.AgentOptions{Model: model, Specialists: []*tacklr.Specialist{nil}}, "must not be nil"},
		"a specialist without a name":  {tacklr.AgentOptions{Model: model, Specialists: []*tacklr.Specialist{{Model: model}}}, "Name is required"},
		"a specialist without a model": {tacklr.AgentOptions{Model: model, Specialists: []*tacklr.Specialist{{Name: "w"}}}, "specialist w: Model is required"},
		"a duplicate specialist":       {tacklr.AgentOptions{Model: model, Specialists: []*tacklr.Specialist{{Name: "w", Model: model}, {Name: "w", Model: model}}}, "duplicate Specialist"},
		"a specialist with a nil tool": {tacklr.AgentOptions{Model: model, Specialists: []*tacklr.Specialist{{Name: "w", Model: model, Tools: []*tacklr.Tool{nil}}}}, "specialist w: a tool is nil"},
		"a nil nested specialist": {tacklr.AgentOptions{Model: model, Specialists: []*tacklr.Specialist{
			{Name: "lead", Model: model, Specialists: []*tacklr.Specialist{nil}},
		}}, "specialist lead"},
		"a nested specialist named as another": {tacklr.AgentOptions{Model: model, Specialists: []*tacklr.Specialist{
			{Name: "w", Model: model}, {Name: "lead", Model: model, Specialists: []*tacklr.Specialist{{Name: "w", Model: model}}},
		}}, "duplicate Specialist name w"},
		"a specialist on a model that reports no window": {tacklr.AgentOptions{Model: openai.New(nil).WithModel("o3"), Specialists: []*tacklr.Specialist{{Name: "w", Model: model}}}, "specialist w: tacklr: resolve model context window"},
		"a skill directory without SKILL.md":             {tacklr.AgentOptions{Model: model, Skills: skills.Dir{Root: broken}}, "initialize skills"},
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

// closer is a resource that counts its closes and fails them with err.
type closer struct {
	closes *int
	err    error
}

func (c closer) Close() error {
	*c.closes++
	return c.err
}

// TestResource_aSessionKeepsWhatItsToolsOpenUntilItsRunnerCloses: a
// resource a tool opens is open for the session's later calls and closes
// once with the runner, also when its close fails; one whose open failed
// is opened again.
func TestResource_aSessionKeepsWhatItsToolsOpenUntilItsRunnerCloses(t *testing.T) {
	t.Parallel()
	opens, closes := 0, 0
	conn := tacklr.NewTool(tacklr.ToolConfig{Name: "conn", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		_, err := tacklr.Resource(cc, "db", func() (closer, error) {
			if opens++; opens == 1 {
				return closer{}, errors.New("db down")
			}
			return closer{closes: &closes, err: errors.New("already gone")}, nil
		})
		return "connected", err
	}})
	r := tacklr.NewToolRunner(tacklr.Turn{ID: "res"}, "", []*tacklr.Tool{conn})
	in := tacklr.CallIn{Tool: call("c", "conn", "{}")}

	down := text(run(t, r, tacklr.State{}, in))
	run(t, r, tacklr.State{}, in)
	run(t, r, tacklr.State{}, in)
	r.Close()

	if !strings.Contains(down, "db down") || opens != 2 || closes != 1 {
		t.Fatalf("first call %q, %d opens, %d closes; want the open's failure, then one open kept and closed once", down, opens, closes)
	}
}

// skillPack is a local skills directory with one skill.
func skillPack(t *testing.T, name, description, instructions string) skills.Dir {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, name), 0o755); err != nil {
		t.Fatal(err)
	}
	body := "---\nname: " + name + "\ndescription: " + description + "\n---\n\n" + instructions + "\n"
	if err := os.WriteFile(filepath.Join(root, name, "SKILL.md"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return skills.Dir{Root: root}
}

// TestHarness_twoBuildsSendTheSameRequestPrefix: two harnesses built
// from the same inputs, as on two workers, send the model the same tools
// in the same order and the same system prompt, so the provider's prompt
// cache holds across a rebuild. The tools are the MCP server's in name
// order,
// and the prompt carries the skills catalog, the specialists in name order,
// the knowledge store and the host's instructions. read_skill reads a
// skill's body, and an MCP tool runs on its server, with its server's
// middleware.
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
	eng, err := brain.NewEngine(brain.NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	model, provider := scripted(t)
	opts := tacklr.AgentOptions{
		Model: model, MaxWindowSize: 8192, SystemPrompt: "be brief",
		MCP: mcp.Client{},
		MCPConfigs: []session.MCPServer{
			{Name: "svc", Type: session.MCPHTTP, URL: hs.URL},
		},
		MCPMiddleware: map[string][]tacklr.Middleware{"svc": {{After: func(_ context.Context, _ tacklr.ToolInvocation, output string) (string, error) {
			return output + " (checked)", nil
		}}}},
		Skills: skillPack(t, "research", "Research carefully", "Verify claims."),
		Brain:  eng, SearchNamespace: storetest.Namespace(t, "org", "acme"),
		Specialists: []*tacklr.Specialist{{Name: "writer", Description: "Writes.", Model: model}, {Name: "analyst", Model: model}},
	}
	var skill []string
	var ran string
	for range 2 {
		h := harness(t, opts, tacklr.Turn{ID: "prefix"})
		st := prompt(t, h, tacklr.State{}, "go")
		if _, _, _, err := h.Infer(t.Context(), st, newStream(t).out); err != nil {
			t.Fatal(err)
		}
		skill = append(skill, result(t, h.ToolRunner, st, call("s1", "read_skill", `{"name":"research"}`)), result(t, h.ToolRunner, st, call("s2", "read_skill", `{"name":"missing"}`)))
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
	system := one.msgs[0].Content
	analyst, writer := strings.Index(system, " - analyst\n"), strings.Index(system, " - writer: Writes.\n")
	if !containsAll(system, "- research: Research carefully", "search the knowledge store", "be brief") || analyst < 0 || writer < analyst {
		t.Fatalf("system prompt = %s, want the skills, the specialists in name order, the knowledge store and the host's instructions", system)
	}
	if !strings.Contains(skill[0], "Verify claims.") || !strings.Contains(skill[1], `unknown skill "missing"`) {
		t.Fatalf("read_skill = %q, want the body, then the unknown name", skill[:2])
	}
	if !strings.Contains(ran, "alpha ran (checked)") {
		t.Fatalf("MCP tool = %q, want its server's answer through its middleware", ran)
	}
}

// TestHarness_anMCPServerConnectsWithItsCredential: an MCP server with a
// Credential connects with the token the host's Credentials gives for
// the root session; the harness of a session whose credential the host
// does not have, or of a host with no Credentials, fails with the
// credentials expired, so a later build has the same tools; one the
// server refuses fails with its refusal.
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
	build := func(creds mount.Credentials) (*tacklr.Harness, error) {
		return a.Harness(t.Context(), tacklr.Turn{ID: "s", Credentials: creds})
	}

	h, err := build(testcreds.New(mount.Credential{Name: session.MCPCredential("kb"), Token: "kb-secret"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	found := text(run(t, h.ToolRunner, tacklr.State{}, tacklr.CallIn{Tool: message.ToolCall{ID: "k1", Name: "search", Namespace: "kb", Arguments: "{}"}}))
	_, missing := build(testcreds.New())
	_, none := build(nil)
	_, refused := build(testcreds.New(mount.Credential{Name: session.MCPCredential("kb"), Token: "wrong"}))

	if found != "found" || !errors.Is(missing, tacklr.ErrAuthExpired) || !errors.Is(none, tacklr.ErrAuthExpired) || refused == nil {
		t.Fatalf("found %q, without the credential %v, without credentials %v, refused %v; want found, then the credentials expired, then the server's refusal", found, missing, none, refused)
	}
}
