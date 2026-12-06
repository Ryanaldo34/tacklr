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
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/mcp"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/skills"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// TestNewHarness_refusesAnInvalidConfiguration: each broken option fails
// construction with an error that names it, a turn of an unknown
// specialist is not found, and a valid configuration without a window
// takes the model's window.
func TestNewHarness_refusesAnInvalidConfiguration(t *testing.T) {
	t.Parallel()
	model := testkit.HTTPModel(t, nil)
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
		"a specialist without a model": {tacklr.AgentOptions{Model: model, Specialists: []*tacklr.Specialist{{Name: "w"}}}, "specialist w: tacklr: AgentOptions.Model is required"},
		"a duplicate specialist":       {tacklr.AgentOptions{Model: model, Specialists: []*tacklr.Specialist{{Name: "w", Model: model}, {Name: "w", Model: model}}}, "duplicate Specialist"},
		"a specialist with a nil tool": {tacklr.AgentOptions{Model: model, Specialists: []*tacklr.Specialist{{Name: "w", Model: model, Tools: []*tacklr.Tool{nil}}}}, "specialist w: tacklr: AgentOptions.Tools[0] is nil"},
		"a nil nested specialist": {tacklr.AgentOptions{Model: model, Specialists: []*tacklr.Specialist{
			{Name: "lead", Model: model, Specialists: []*tacklr.Specialist{nil}},
		}}, "specialist lead"},
		"a nested specialist named as another": {tacklr.AgentOptions{Model: model, Specialists: []*tacklr.Specialist{
			{Name: "w", Model: model}, {Name: "lead", Model: model, Specialists: []*tacklr.Specialist{{Name: "w", Model: model}}},
		}}, "duplicate Specialist name w"},
		"a skill directory without SKILL.md": {tacklr.AgentOptions{Model: model, Skills: skills.Dir{Root: broken}}, "initialize skills"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if tc.opts.Model != nil && name != "a model that reports no window" {
				tc.opts.MaxWindowSize = 8192
			}

			_, err := tacklr.NewHarness(t.Context(), tc.opts, tacklr.Turn{})

			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("construct = %v, want an error naming %q", err, tc.want)
			}
		})
	}
	if _, err := tacklr.NewHarness(t.Context(), tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, tacklr.Turn{Specialist: "gone"}); !errors.Is(err, tacklr.ErrInvalid) {
		t.Fatalf("a turn of an unknown specialist = %v, want invalid", err)
	}
	if _, err := tacklr.NewAgent(t.Context(), tacklr.AgentOptions{Model: openai.New(nil).WithModel("o3")}); err != nil {
		t.Fatalf("an agent on a model that reports its window = %v, want it built", err)
	}
	a, err := tacklr.NewAgent(t.Context(), tacklr.AgentOptions{Model: model, MaxWindowSize: 8192})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Harness(t.Context(), tacklr.Turn{Specialist: "removed"}); !errors.Is(err, tacklr.ErrNotFound) {
		t.Fatalf("the harness of a specialist the agent no longer has = %v, want not found", err)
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

// TestResource_aSessionKeepsWhatItsToolsOpenUntilItsHarnessCloses: a
// resource a tool opens is open for the session's later calls and closes
// once with the harness, also when its close fails; one whose open failed
// is opened again.
func TestResource_aSessionKeepsWhatItsToolsOpenUntilItsHarnessCloses(t *testing.T) {
	t.Parallel()
	// Arrange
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
	model, _ := scripted(t)
	a, err := tacklr.NewAgent(t.Context(), tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{conn}})
	if err != nil {
		t.Fatal(err)
	}
	h, err := a.Harness(t.Context(), tacklr.Turn{ID: "res"})
	if err != nil {
		t.Fatal(err)
	}
	run := func() string {
		out, err := h.RunCall(t.Context(), tacklr.State{}, nil, tacklr.CallIn{Tool: call("c", "conn", "{}")}, tacklr.Effects{}, newStream(t).out)
		if err != nil {
			t.Fatal(err)
		}
		return out.Text()
	}

	// Act
	down := run()
	run()
	run()
	h.Close()

	// Assert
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

// TestNewHarness_twoBuildsSendTheSameRequestPrefix: two harnesses built
// from the same inputs, as on two workers, send the model the same tools
// in the same order and the same system prompt, so the provider's prompt
// cache holds across a rebuild. The tools are the MCP server's in name
// order,
// and the prompt carries the skills catalog, the specialists in name order,
// the knowledge store and the host's instructions. read_skill reads a
// skill's body, and an MCP tool runs on its server, with its server's
// middleware.
func TestNewHarness_twoBuildsSendTheSameRequestPrefix(t *testing.T) {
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
		MCPMiddleware: map[string][]tacklr.Middleware{"svc": {{After: func(_ context.Context, _ tacklr.ToolInvocation, res tacklr.ToolOutcome) (tacklr.ToolOutcome, error) {
			res.Output += " (checked)"
			return res, nil
		}}}},
		Skills: skillPack(t, "research", "Research carefully", "Verify claims."),
		Brain:  eng, SearchNamespace: storetest.Namespace(t, "org", "acme"),
		Specialists: []*tacklr.Specialist{{Name: "writer", Description: "Writes.", Model: model}, {Name: "analyst", Model: model}},
	}
	var skill []string
	var ran string
	for range 2 {
		h := newHarness(t, "prefix", opts)
		prompt(t, h, "go")
		if _, err := h.Infer(t.Context(), newStream(t).out); err != nil {
			t.Fatal(err)
		}
		skill = append(skill, result(t, h, call("s1", "read_skill", `{"name":"research"}`)), result(t, h, call("s2", "read_skill", `{"name":"missing"}`)))
		ran = result(t, h, message.ToolCall{ID: "m1", Name: "alpha", Namespace: "svc", Arguments: "{}"})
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
// the root session; one whose credential the host does not have, or a
// host with no Credentials, is skipped.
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
	search := message.ToolCall{ID: "k1", Name: "search", Namespace: "kb", Arguments: "{}"}
	got := map[string]string{}

	// Act
	for name, creds := range map[string]mount.Credentials{
		"the host's credential": testcreds.New(mount.Credential{Name: session.MCPCredential("kb"), Token: "kb-secret"}),
		"no such credential":    testcreds.New(),
		"no credentials":        nil,
	} {
		got[name] = result(t, harnessFor(t, opts, tacklr.Turn{ID: "s", Root: "s", Credentials: creds}), search)
	}

	// Assert
	if got["the host's credential"] != "found" || !strings.Contains(got["no such credential"], "not a registered tool") || !strings.Contains(got["no credentials"], "not a registered tool") {
		t.Fatalf("results %q; want found with the credential, the server skipped without", got)
	}
}
