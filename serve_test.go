package tacklr

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/harness"

	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/faultproxy"
	"github.com/ryanaldo34/tacklr/internal/testtls"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/skills"
)

// link is an engine's registry served over TLS 1.3 and HTTP/2 with
// verified client certificates, and the TLS configs of its peers.
type link struct {
	registry *registry.Server
	url      *url.URL
	server   *tls.Config
	client   *tls.Config
	ca       *testtls.Authority
}

func startEngine(t *testing.T, config registry.Config) link {
	t.Helper()
	ca := testtls.NewAuthority(t)
	server := ca.ServerConfig(t)
	server.ClientAuth = tls.RequireAndVerifyClientCert
	r := registry.New(config)
	srv := httptest.NewUnstartedServer(r)
	srv.EnableHTTP2 = true
	srv.TLS = server
	srv.StartTLS()
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	return link{registry: r, url: u, server: server, client: testtls.ClientConfig(t, ca, ca), ca: ca}
}

// proxy is a fault proxy in front of l's engine, which dials it as l's
// agent host does.
func (l link) proxy(t *testing.T) *faultproxy.Proxy {
	t.Helper()
	return faultproxy.StartTLS(t, l.url, l.server, l.client)
}

// running is an agent host that serves until its test ends: streams gets each
// stream it attached, which it echoes, and served gets serve's error.
type running struct {
	streams chan *hostStream
	served  chan error
}

func startAgentHost(t *testing.T, address string, config *tls.Config, manifest agenthost.Manifest, secrets agenthost.Secrets) running {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	b := running{streams: make(chan *hostStream, 8), served: make(chan error, 1)}
	echo := func(_ context.Context, _ agenthost.Work, s *hostStream) {
		b.streams <- s
		for {
			e, err := s.Recv()
			if err != nil || s.Send(e) != nil {
				return
			}
		}
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		b.served <- serve(ctx, Link{URL: address, TLS: config, Backoff: time.Millisecond}, manifest, secrets, echo)
	}()
	t.Cleanup(func() {
		cancel()
		<-ended
	})
	return b
}

func testManifest(version string) (agenthost.Manifest, agenthost.Secrets) {
	schema := map[string]any{"type": "object", "properties": map[string]any{}, "additionalProperties": false, "required": []any{}}
	return agenthost.Manifest{
		AgentHost: agenthost.Info{Name: "acme-agents", Version: version},
		Models:    []agenthost.Model{{Name: "main", Provider: "claude", Model: "claude-opus-5-5", Window: 8192}},
		Tools:     []agenthost.Tool{{Name: "lookup", Description: "Look up a customer", Access: []string{"read"}, Parallel: true, Strict: true, Schema: schema}},
		Agents:    []agenthost.Agent{{Name: "support", Default: true, Model: "main", Prompt: []agenthost.Section{{Name: "role", Text: "<role>support</role>"}}, Tools: []string{"lookup"}}},
	}, agenthost.Secrets{
		Providers: map[string]agenthost.Provider{"claude": {Kind: "anthropic", APIKey: "sk-test"}},
	}
}

// echoed sends e on s and returns what the agent host echoed.
func echoed(t *testing.T, s *registry.Stream, e agenthost.Envelope) agenthost.Envelope {
	t.Helper()
	require.NoError(t, s.Send(e))
	got, err := s.Recv()
	require.NoError(t, err)
	return got
}

func TestTheEngineRefusesAnInvalidManifestWithEveryFailure(t *testing.T) {
	l := startEngine(t, registry.Config{})
	manifest, secrets := testManifest("1")
	manifest.AgentHost.Name = ""
	manifest.Agents[0].Model = "unknown"
	manifest.Tools = append(manifest.Tools, agenthost.Tool{Name: "search", Schema: manifest.Tools[0].Schema, Builtin: "knowledge"})

	err := <-startAgentHost(t, l.url.String(), l.client, manifest, secrets).served

	require.ErrorIs(t, err, ErrInvalid)
	require.ErrorContains(t, err, "agent_host.name is required")
	require.ErrorContains(t, err, `agents[0]: model "unknown" is none of models`)
	require.ErrorContains(t, err, "tools[1]: built-in search needs knowledge")
}

func TestALaterRegistrationReplacesTheActiveOneWhichDrains(t *testing.T) {
	l := startEngine(t, registry.Config{})
	first, secrets := testManifest("1")
	second, _ := testManifest("2")
	raw, err := json.Marshal(first)
	require.NoError(t, err)
	a := startAgentHost(t, l.url.String(), l.client, first, secrets)
	old, err := l.registry.Current(t.Context())
	require.NoError(t, err)
	draining, err := old.Open(t.Context(), agenthost.EndpointCall)
	require.NoError(t, err)
	<-a.streams
	echo := echoed(t, draining, agenthost.New("hello", map[string]string{}, map[string]int{"n": 1}))
	b := startAgentHost(t, l.url.String(), l.client, second, secrets)
	hello := agenthost.New("hello", map[string]string{}, struct{}{})

	<-old.Done()
	latest, latestErr := l.registry.Current(t.Context())
	_, retiredErr := old.Open(t.Context(), agenthost.EndpointCall)
	_, openErr := latest.Open(t.Context(), agenthost.EndpointCall)
	drained := echoed(t, draining, hello)
	draining.Close()
	replacedErr := <-a.served

	require.Equal(t, agenthost.Digest(raw), old.Digest)
	require.Equal(t, first, old.Manifest)
	require.Equal(t, secrets, old.Secrets)
	require.Equal(t, agenthost.New("hello", map[string]string{}, map[string]int{"n": 1}), echo)
	require.NoError(t, latestErr)
	require.Equal(t, second, latest.Manifest)
	require.ErrorIs(t, retiredErr, registry.ErrRetired)
	require.NoError(t, openErr)
	require.NotNil(t, <-b.streams)
	require.Equal(t, hello, drained)
	require.ErrorIs(t, replacedErr, ErrReplaced)
}

func TestAHungUpRegistrationIsRemovedAndTheAgentHostRegistersAgain(t *testing.T) {
	l := startEngine(t, registry.Config{})
	p := l.proxy(t)
	manifest, secrets := testManifest("1")
	b := startAgentHost(t, p.URL(), l.client, manifest, secrets)
	old, err := l.registry.Current(t.Context())
	require.NoError(t, err)
	lost, err := old.Open(t.Context(), agenthost.EndpointCall)
	require.NoError(t, err)
	<-b.streams

	p.Cut(func(r *http.Request) bool { return r.URL.Path == agenthost.PathRegister })
	<-old.Done()
	_, lostErr := lost.Recv()
	sendErr := lost.Send(agenthost.New("hello", nil, struct{}{}))
	again, againErr := l.registry.Current(t.Context())
	_, openErr := again.Open(t.Context(), agenthost.EndpointCall)

	require.Error(t, lostErr)
	require.Error(t, sendErr)
	require.NoError(t, againErr)
	require.NotSame(t, old, again)
	require.NoError(t, openErr)
	require.NotNil(t, <-b.streams)
}

func TestServeRefusesAnAgentHostTheEngineWouldRefuseWithEveryFailure(t *testing.T) {
	// Arrange
	ask := NewTool(ToolConfig{Name: "ask_user", Handler: func() (string, error) { return "", nil }})
	b := AgentHost{Name: "acme", Tools: []*Tool{ask}, Agents: []HostedAgent{{Name: "support", Model: "main", BuiltinsDisabled: []string{"teleport"}}}}

	// Act
	err := Serve(t.Context(), Link{}, b)

	// Assert
	require.ErrorIs(t, err, ErrInvalid)
	require.ErrorContains(t, err, `name "ask_user" is empty or another tool's`)
	require.ErrorContains(t, err, `agents[0]: disabled built-in "teleport" is no built-in tool or group`)
	require.ErrorContains(t, err, `agents[0]: model "main" is none of models`)
}

// peer registers testManifest's agent host with an engine and runs handle on
// each stream the engine opens, and is the harness of its agent for
// session s1.
func peer(t *testing.T, handle workHandler) *harness.Harness {
	t.Helper()
	l := startEngine(t, registry.Config{})
	manifest, secrets := testManifest("1")
	return peerVia(t, l, l.url.String(), manifest, secrets, handle)
}

// peerVia is peer of an agent host of manifest and secrets with l's
// engine, which the agent host reaches at url.
func peerVia(t *testing.T, l link, url string, manifest agenthost.Manifest, secrets agenthost.Secrets, handle workHandler) *harness.Harness {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() {
		served <- serve(ctx, Link{URL: url, TLS: l.client, Backoff: time.Millisecond}, manifest, secrets, handle)
	}()
	t.Cleanup(func() {
		cancel()
		<-served
	})
	reg, err := l.registry.Current(t.Context())
	require.NoError(t, err)
	h, err := (&harness.Registered{Registration: reg}).Harness(t.Context(), harness.Turn{ID: "s1"})
	require.NoError(t, err)
	t.Cleanup(h.Close)
	return h
}

// lookup runs a call of the agent host's lookup tool with r, and is its
// outcome and Logged.
func lookup(t *testing.T, r *harness.Harness) (harness.CallOut, harness.Logged) {
	t.Helper()
	out, logged, err := lookupIn(t.Context(), r, "c1")
	require.NoError(t, err)
	return out, logged
}

// lookupIn runs a call id of the agent host's lookup tool with r in ctx.
func lookupIn(ctx context.Context, r *harness.Harness, id string) (harness.CallOut, harness.Logged, error) {
	effects := harness.Effects{Record: func(context.Context, harness.Effect) error { return nil }}
	return r.RunCall(ctx, harness.State{}, nil, harness.CallIn{Tool: message.ToolCall{ID: id, Name: "lookup", Arguments: "{}"}}, effects, func(session.Event) {})
}

func TestACallOfAToolTheAgentHostDoesNotHaveIsTheUnknownToolCorrection(t *testing.T) {
	// Arrange
	r := peer(t, func(ctx context.Context, _ agenthost.Work, s *hostStream) { serveCall(ctx, nil, nil, s) })

	// Act
	out, _ := lookup(t, r)

	// Assert
	require.Equal(t, "lookup: not found. That is not a registered tool. Use a name from the available tools", out.Result.Content)
}

func TestAnAgentHostThatBreaksTheCallProtocolFailsTheCall(t *testing.T) {
	// Arrange
	answers := make(chan agenthost.Envelope, 2)
	r := peer(t, func(_ context.Context, _ agenthost.Work, s *hostStream) {
		if _, err := s.Recv(); err != nil {
			return
		}
		bad := agenthost.New(agenthost.TypeStateGet, nil, "not a key")
		bad.ID = 1
		_ = s.Send(bad)
		if e, err := s.Recv(); err == nil {
			answers <- e
		}
		_ = s.Send(agenthost.New("teleport", nil, struct{}{}))
		if e, err := s.Recv(); err == nil {
			answers <- e
		}
	})

	// Act
	out, _ := lookup(t, r)

	// Assert
	require.Contains(t, out.Result.Content, `protocol violation: a call cannot send "teleport"`)
	require.Equal(t, agenthost.TypeError, (<-answers).Type)
	require.Equal(t, agenthost.TypeViolation, (<-answers).Type)
}

func TestAnAgentHostThatBreaksTheProtocolInAJobFailsTheJob(t *testing.T) {
	// Arrange
	violation := make(chan agenthost.Envelope, 1)
	r := peer(t, func(_ context.Context, _ agenthost.Work, s *hostStream) {
		request := func(typ string, body any, id uint64) {
			e := agenthost.New(typ, nil, body)
			e.ID = id
			_ = s.Send(e)
			_, _ = s.Recv()
		}
		if _, err := s.Recv(); err != nil {
			return
		}
		request(agenthost.TypeJobQueue, agenthost.Key{Key: "ci"}, 1)
		request(agenthost.TypeEnd, agenthost.End{Output: "queued"}, 2)
		bad := agenthost.New("teleport", nil, struct{}{})
		bad.Job = "ci"
		_ = s.Send(bad)
		if e, err := s.Recv(); err == nil {
			violation <- e
		}
	})
	out, logged := lookup(t, r)
	run := logged(true)[out.Queued[0].ID]

	// Act
	var ended error
	err := run(t.Context(), harness.Effects{}, func(session.Event) {}, func(_ string, err error) error {
		ended = err
		return nil
	})

	// Assert
	require.NoError(t, err)
	require.ErrorContains(t, ended, `protocol violation: job ci cannot send "teleport"`)
	require.Equal(t, agenthost.TypeViolation, (<-violation).Type)
}

func TestACallWhoseAgentHostDoesNotAttachIsLost(t *testing.T) {
	// Arrange
	l := startEngine(t, registry.Config{AttachTimeout: 50 * time.Millisecond})
	p := l.proxy(t)
	p.Set(faultproxy.Rule{Match: func(r *http.Request) bool { return r.URL.Path == agenthost.EndpointCall.Path() }, Fault: faultproxy.Answer(http.StatusServiceUnavailable, "attach refused")})
	manifest, secrets := testManifest("1")
	r := peerVia(t, l, p.URL(), manifest, secrets, func(context.Context, agenthost.Work, *hostStream) {})

	// Act
	_, logged, err := lookupIn(t.Context(), r, "c1")

	// Assert
	require.ErrorIs(t, err, registry.ErrLost)
	require.Empty(t, logged(false))
}

func TestAnAgentHostThatBreaksTheMiddlewareProtocolFailsTheCall(t *testing.T) {
	// Arrange
	answers := []agenthost.Envelope{
		agenthost.New(agenthost.TypeResult, nil, agenthost.Instructions{Instructions: []agenthost.Instruction{{Kind: "maybe"}}}),
		agenthost.New("teleport", nil, struct{}{}),
	}
	var served atomic.Int32
	l := startEngine(t, registry.Config{})
	manifest, secrets := testManifest("1")
	manifest.Tools[0].Middleware = agenthost.Middleware{Before: true}
	r := peerVia(t, l, l.url.String(), manifest, secrets, func(_ context.Context, _ agenthost.Work, s *hostStream) {
		e, err := s.Recv()
		if i := int(served.Add(1)) - 1; err == nil && i < len(answers) {
			answer := answers[i]
			answer.Re = e.ID
			_ = s.Send(answer)
			_, _ = s.Recv()
		}
	})
	ended, cancel := context.WithCancel(t.Context())
	cancel()

	// Act
	unknownKind, _, unknownErr := lookupIn(t.Context(), r, "c1")
	wrongAnswer, _, wrongErr := lookupIn(t.Context(), r, "c2")
	_, _, hungUp := lookupIn(t.Context(), r, "c3")
	cancelled, _, cancelledErr := lookupIn(ended, r, "c4")

	// Assert
	require.NoError(t, errors.Join(unknownErr, wrongErr, cancelledErr))
	require.Contains(t, unknownKind.Result.Content, `protocol violation: the agent host's middleware gave instruction "maybe"`)
	require.Contains(t, wrongAnswer.Result.Content, `protocol violation: the agent host answered before with "teleport"`)
	require.ErrorIs(t, hungUp, registry.ErrLost)
	require.Contains(t, cancelled.Result.Content, context.Canceled.Error())
}

// manifestOf is b's manifest and secrets, with the main model, and the
// tools b serves.
func manifestOf(t *testing.T, b AgentHost) (agenthost.Manifest, agenthost.Secrets, map[string]*Tool) {
	t.Helper()
	b.Name, b.Models = "acme", []ModelProfile{{Name: "main", Kind: "openai", APIKey: "sk", Model: "gpt"}}
	m, s, tools, err := b.manifest(t.Context())
	require.NoError(t, err)
	return m, s, tools
}

func TestManifestGivesEachSessionTheBuiltinsItsAgentHostConfiguresAndItDoesNotDisable(t *testing.T) {
	// Arrange
	skill := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(skill, "research"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(skill, "research", "SKILL.md"), []byte("---\nname: research\ndescription: Research carefully\n---\n\nVerify claims.\n"), 0o644))
	b := AgentHost{
		Knowledge: &Knowledge{
			Store: KnowledgeBackend{Kind: "postgres", DSN: "postgres://brain"}, Graph: &KnowledgeBackend{Kind: "helixgraph", DSN: "http://graph"},
			Embedder:  &KnowledgeEmbedder{Model: "embed", Dimensions: 8, Endpoint: "http://embed", APIKey: "ek"},
			Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}},
			Kinds: knowledge.KindCatalog{"note": {Kind: "note", Description: "A note.", Fields: []knowledge.FieldSpec{
				{Name: "tone", Type: knowledge.FieldTypeString, Required: true, Enum: []string{"dry", "warm"}, Description: "How it reads."}, {Name: "draft", Type: knowledge.FieldTypeBoolean},
			}}},
			Relations:  []knowledge.RelationSpec{{Relation: "about", Description: "What a note is about.", From: []string{"note"}}},
			WriteKinds: []string{"note"},
		},
		Sandbox: &Sandbox{Supervisors: []SandboxSupervisor{{Address: "supervisor:7443"}}},
		Exa:     NewExa("k"),
		Skills:  skills.Dir{Root: skill},
		Agents: []HostedAgent{
			{Name: "support", Default: true, Model: "main", Instructions: "Be brief.", Specialists: []string{"researcher", "auditor"}},
			{Name: "quiet", Model: "main", BuiltinsDisabled: []string{"knowledge", "run_command", "plan"}},
		},
		Specialists: []HostedSpecialist{{Name: "researcher", Description: "Digs.", Model: "main"}, {Name: "auditor", Model: "main"}},
	}

	// Act
	m, s, tools := manifestOf(t, b)
	b.Agents, b.Specialists = b.Agents[1:], nil
	b.Agents[0].Default = true
	off, offSecrets, _ := manifestOf(t, b)

	// Assert
	require.Equal(t, []string{
		"ask_user", "list_children", "cancel_child", "search", "open", "related", "save", "link",
		"create_plan", "edit_plan", "complete_todo", "list_plan", "run_command", "read_skill", "spawn_specialist", "web_search", "web_fetch",
	}, m.Agents[0].Tools)
	require.Equal(t, []string{"ask_user", "list_children", "cancel_child", "read_skill", "web_search", "web_fetch"}, m.Agents[1].Tools)
	require.True(t, m.Agents[0].PlanLock)
	require.False(t, m.Agents[1].PlanLock)
	prompt := agenthost.Join(m.Agents[0].Prompt)
	require.Contains(t, prompt, "Be brief.")
	require.Contains(t, prompt, " - auditor\n - researcher: Digs.\n")
	require.Contains(t, prompt, "research: Research carefully")
	require.Contains(t, tools["save"].description, "- note: A note. Fields: tone (string, required, one of dry|warm) How it reads.; draft (boolean).")
	require.Contains(t, tools["link"].description, "- about (note → any): What a note is about.")
	require.Equal(t, &agenthost.EmbedderSecrets{Endpoint: "http://embed", APIKey: "ek"}, s.Brain.Embedder)
	require.Equal(t, []any{"note"}, tools["save"].parameters["properties"].(map[string]any)["kind"].(map[string]any)["enum"])
	require.True(t, m.Sandbox)
	require.Equal(t, []agenthost.Supervisor{{Address: "supervisor:7443"}}, s.Sandbox.Supervisors)
	require.False(t, off.Sandbox)
	require.Nil(t, offSecrets.Sandbox)
}

func TestServeFailsWithTheErrorOfSkillsItCannotList(t *testing.T) {
	// Arrange
	broken := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(broken, "empty"), 0o755))
	b := AgentHost{Name: "acme", Skills: skills.Dir{Root: broken}, Agents: []HostedAgent{{Name: "support", Model: "main"}}}

	// Act
	err := Serve(t.Context(), Link{}, b)

	// Assert
	require.ErrorContains(t, err, "tacklr: list the agent host's skills: ")
}

func TestAHostedMCPServerConnectsWithItsSecretHeaders(t *testing.T) {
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
	kb := session.MCPServer{Name: "kb", Type: session.MCPHTTP, URL: hs.URL, Headers: []session.MCPHeader{{Name: "X-Tenant", Value: "acme"}}}
	h := Linked(t, AgentHost{
		MCP:    []HostedMCP{{Server: kb, Retry: &Retry{Attempts: 2}}},
		Agents: []HostedAgent{{Name: "support", Default: true, Model: "main", MCP: []string{"kb"}, BuiltinsDisabled: []string{"plan", "ask", "children"}}},
	}, Linking{Turn: harness.Turn{ID: "s"}})
	effects := harness.Effects{Record: func(context.Context, harness.Effect) error { return nil }}

	// Act
	out, _, err := h.RunCall(t.Context(), harness.State{}, nil, harness.CallIn{Tool: message.ToolCall{ID: "k1", Name: "search", Namespace: "kb", Arguments: "{}"}}, effects, func(session.Event) {})

	// Assert
	require.NoError(t, err)
	require.Equal(t, "found", out.Result.Content)
}
