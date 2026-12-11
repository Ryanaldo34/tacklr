package tacklr

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"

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

	err := <-startAgentHost(t, l.url.String(), l.client, manifest, secrets).served

	require.ErrorIs(t, err, ErrInvalid)
	require.ErrorContains(t, err, "agent_host.name is required")
	require.ErrorContains(t, err, `agents[0]: model "unknown" is none of models`)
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

// saying is the URL of a model provider that answers the prompt "go" with
// a call of tc, and anything else with the content of the last message
// it got.
func saying(t *testing.T, tc message.ToolCall) string {
	t.Helper()
	return openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if last := openaitest.LastMessage(msgs); last.Role != message.RoleUser || last.Content != "go" {
			return openaitest.Text(last.Content)
		}
		return openaitest.Calls(tc)
	})
}

// turnOf is the result of one turn, prompted "go", of a session of an
// engine on a memory ledger over l's registry.
func turnOf(t *testing.T, l link) string {
	t.Helper()
	e, err := engine.New(engine.Config{Ledger: memory.New(), Registry: l.registry, Addr: "proc", Backoff: time.Millisecond})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Shutdown(context.Background())) })
	ctx := t.Context()
	id, err := e.CreateSession(ctx, session.Create{})
	require.NoError(t, err)
	sub, err := e.Subscribe(ctx, id, 0)
	require.NoError(t, err)
	require.NoError(t, e.Prompt(ctx, id, session.Prompt{Text: "go"}))
	for ev := range sub.Events() {
		if ev.Type == session.EventComplete || ev.Type == session.EventError {
			break
		}
	}
	st, err := e.Status(ctx, id)
	require.NoError(t, err)
	return st.Result
}

// called is the result of a call tc in one turn of a session of an engine
// whose agent host is b, which serves the call with its built-ins, but
// the plan's, on the default agent.
func called(t *testing.T, b AgentHost, tc message.ToolCall) string {
	t.Helper()
	l := startEngine(t, registry.Config{})
	b.Name = "acme"
	b.Models = []ModelProfile{{Name: "main", Kind: "openai", Endpoint: saying(t, tc), APIKey: "sk-test", Model: "gpt-4o", Window: 8192}}
	b.Agents = []HostedAgent{{Name: "support", Default: true, Model: "main", BuiltinsDisabled: []string{"plan"}}}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- Serve(ctx, Link{URL: l.url.String(), TLS: l.client, Backoff: time.Millisecond}, b) }()
	t.Cleanup(func() {
		cancel()
		<-served
	})
	_, err := l.registry.Current(t.Context())
	require.NoError(t, err)
	return turnOf(t, l)
}

// lookedUp is the result of a call of the agent host's lookup tool in one
// turn of a session of an engine at l whose agent host of manifest, linked
// at url, runs handle on each stream the engine opens.
func lookedUp(t *testing.T, l link, url string, manifest agenthost.Manifest, handle workHandler) string {
	t.Helper()
	_, secrets := testManifest("1")
	secrets.Providers["claude"] = agenthost.Provider{Kind: "openai", Endpoint: saying(t, message.ToolCall{ID: "c1", Name: "lookup", Arguments: "{}"}), APIKey: "sk-test"}
	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() {
		served <- serve(ctx, Link{URL: url, TLS: l.client, Backoff: time.Millisecond}, manifest, secrets, handle)
	}()
	t.Cleanup(func() {
		cancel()
		<-served
	})
	_, err := l.registry.Current(t.Context())
	require.NoError(t, err)
	return turnOf(t, l)
}

// serveTools serves a stream the engine opens as the agent host of tools
// does.
func serveTools(tools map[string]*Tool) workHandler {
	return func(ctx context.Context, w agenthost.Work, s *hostStream) {
		if w.Endpoint == agenthost.EndpointCall {
			serveCall(ctx, tools, nil, s)
		}
	}
}

func TestACallOfAToolTheAgentHostDoesNotHaveIsTheUnknownToolCorrection(t *testing.T) {
	// Arrange
	manifest, _ := testManifest("1")

	// Act
	l := startEngine(t, registry.Config{})
	got := lookedUp(t, l, l.url.String(), manifest, serveTools(nil))

	// Assert
	require.Equal(t, "lookup: not found. That is not a registered tool. Use a name from the available tools", got)
}

func TestAnAgentHostThatBreaksTheCallProtocolFailsTheCall(t *testing.T) {
	// Arrange
	answers := make(chan agenthost.Envelope, 2)
	manifest, _ := testManifest("1")
	handle := func(_ context.Context, _ agenthost.Work, s *hostStream) {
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
	}

	// Act
	l := startEngine(t, registry.Config{})
	got := lookedUp(t, l, l.url.String(), manifest, handle)

	// Assert
	require.Contains(t, got, `protocol violation: a call cannot send "teleport"`)
	require.Equal(t, agenthost.TypeError, (<-answers).Type)
	require.Equal(t, agenthost.TypeViolation, (<-answers).Type)
}

func TestAnAgentHostThatBreaksTheProtocolInAJobFailsTheJob(t *testing.T) {
	// Arrange
	violation := make(chan agenthost.Envelope, 1)
	manifest, _ := testManifest("1")
	handle := func(_ context.Context, _ agenthost.Work, s *hostStream) {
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
	}

	// Act
	l := startEngine(t, registry.Config{})
	got := lookedUp(t, l, l.url.String(), manifest, handle)

	// Assert
	require.Contains(t, got, `protocol violation: job ci cannot send "teleport"`)
	require.Equal(t, agenthost.TypeViolation, (<-violation).Type)
}

func TestACallWhoseAgentHostDoesNotAttachRunsAgain(t *testing.T) {
	// Arrange
	l := startEngine(t, registry.Config{AttachTimeout: 50 * time.Millisecond})
	p := l.proxy(t)
	p.Set(faultproxy.Rule{Match: func(r *http.Request) bool { return r.URL.Path == agenthost.EndpointCall.Path() }, Fault: faultproxy.Answer(http.StatusServiceUnavailable, "attach refused"), Once: true})
	manifest, _ := testManifest("1")
	handle := func(_ context.Context, _ agenthost.Work, s *hostStream) {
		if _, err := s.Recv(); err != nil {
			return
		}
		end := agenthost.New(agenthost.TypeEnd, nil, agenthost.End{Output: "found"})
		end.ID = 1
		_ = s.Send(end)
		_, _ = s.Recv()
	}

	// Act
	got := lookedUp(t, l, p.URL(), manifest, handle)

	// Assert
	require.Equal(t, "found", got)
}

func TestAnAgentHostThatBreaksTheMiddlewareProtocolFailsTheCall(t *testing.T) {
	// Arrange
	for name, tc := range map[string]struct {
		answer agenthost.Envelope
		want   string
	}{
		"an unknown instruction": {agenthost.New(agenthost.TypeResult, nil, agenthost.Instructions{Instructions: []agenthost.Instruction{{Kind: "maybe"}}}), `protocol violation: the agent host's middleware gave instruction "maybe"`},
		"a wrong answer":         {agenthost.New("teleport", nil, struct{}{}), `protocol violation: the agent host answered before with "teleport"`},
	} {
		t.Run(name, func(t *testing.T) {
			manifest, _ := testManifest("1")
			manifest.Tools[0].Middleware = agenthost.Middleware{Before: true}
			handle := func(_ context.Context, _ agenthost.Work, s *hostStream) {
				e, err := s.Recv()
				if err != nil {
					return
				}
				answer := tc.answer
				answer.Re = e.ID
				_ = s.Send(answer)
				_, _ = s.Recv()
			}

			// Act
			l := startEngine(t, registry.Config{})
			got := lookedUp(t, l, l.url.String(), manifest, handle)

			// Assert
			require.Contains(t, got, tc.want)
		})
	}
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
	require.True(t, m.Tools[slices.IndexFunc(m.Tools, func(t agenthost.Tool) bool { return t.Name == "run_command" })].Sandbox)
	require.True(t, m.Sandbox)
	require.Equal(t, []agenthost.Supervisor{{Address: "supervisor:7443"}}, s.Sandbox.Supervisors)
	require.False(t, off.Sandbox)
	require.Nil(t, offSecrets.Sandbox)
}

func TestManifestLeavesOutEachBuiltinWhoseRequirementItsAgentHostLacks(t *testing.T) {
	// Arrange
	b := AgentHost{
		Knowledge: &Knowledge{Store: KnowledgeBackend{Kind: "postgres", DSN: "postgres://brain"}, Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}}},
		Agents:    []HostedAgent{{Name: "support", Default: true, Model: "main"}},
	}

	// Act
	m, _, _ := manifestOf(t, b)

	// Assert
	require.Equal(t, []string{"ask_user", "list_children", "cancel_child", "search", "open", "related", "create_plan", "edit_plan", "complete_todo", "list_plan"}, m.Agents[0].Tools)
}

func TestManifestGivesTheSandboxToEachToolThatUsesIt(t *testing.T) {
	// Arrange
	shell := NewTool(ToolConfig{Name: "shell", Sandbox: true, Handler: func() (string, error) { return "", nil }})
	b := AgentHost{
		Tools:   []*Tool{shell},
		Sandbox: &Sandbox{Supervisors: []SandboxSupervisor{{Address: "supervisor:7443"}}},
		Agents:  []HostedAgent{{Name: "support", Default: true, Model: "main", Tools: []string{"shell"}, BuiltinsDisabled: []string{"run_command"}}},
	}

	// Act
	m, s, _ := manifestOf(t, b)

	// Assert
	var sandboxed []string
	for _, tool := range m.Tools {
		if tool.Sandbox {
			sandboxed = append(sandboxed, tool.Name)
		}
	}
	require.Equal(t, []string{"shell"}, sandboxed)
	require.True(t, m.Sandbox)
	require.Equal(t, []agenthost.Supervisor{{Address: "supervisor:7443"}}, s.Sandbox.Supervisors)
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
