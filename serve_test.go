package tacklr

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/skills"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// engineAt is a Link to an engine's agent host listener, TLS 1.3 and
// HTTP/2 with verified client certificates, that serves each stream with
// handle.
func engineAt(t *testing.T, handle http.HandlerFunc) Link {
	t.Helper()
	ca := tlstest.NewAuthority(t)
	srv := httptest.NewUnstartedServer(handle)
	srv.EnableHTTP2 = true
	srv.TLS = ca.ServerConfig(t)
	srv.TLS.ClientAuth = tls.RequireAndVerifyClientCert
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return Link{URL: srv.URL, TLS: tlstest.ClientConfig(t, ca, ca), Backoff: time.Nanosecond}
}

// answer starts the engine's answer to a stream and sends e on it.
func answer(w http.ResponseWriter, e agenthost.Envelope) {
	w.WriteHeader(http.StatusOK)
	send(w, e)
}

// send sends e on the engine's answer to a stream.
func send(w http.ResponseWriter, e agenthost.Envelope) {
	_ = agenthost.Write(agenthost.NewWriter(w), e)
	_ = http.NewResponseController(w).Flush()
}

// echo serves each stream the agent host attached by sending back each
// frame it gets.
func echo(ctx context.Context, _ agenthost.Work, s *hostStream) {
	for {
		e, err := s.Recv(ctx)
		if err != nil || s.Send(e) != nil {
			return
		}
	}
}

func TestAStreamAnswersFramesThatBreakTheLinkWithAViolationAndEnds(t *testing.T) {
	// Arrange
	toHost, fromEngine := io.Pipe()
	toEngine, fromHost := io.Pipe()
	s := newHostStream(fromHost, toHost)
	oversized := append(binary.BigEndian.AppendUint32(nil, frame.Size+1), frame.Control, 0, 0, 0, 1, 0, 0, 0, 0)
	go func() { _, _ = fromEngine.Write(oversized) }()
	received := make(chan error, 1)

	// Act
	go func() {
		_, err := s.Recv(t.Context())
		received <- err
	}()
	answers := agenthost.NewReader(toEngine)
	violation, err := agenthost.Read(answers)
	_, endErr := agenthost.Read(answers)
	recvErr := <-received
	sendErr := s.Send(agenthost.New("hello", nil, struct{}{}))

	// Assert
	require.NoError(t, err)
	require.Equal(t, agenthost.TypeViolation, violation.Type)
	require.ErrorIs(t, endErr, io.EOF)
	require.ErrorIs(t, recvErr, frame.ErrViolation)
	require.ErrorIs(t, sendErr, io.ErrClosedPipe)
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

func TestServeEndsWithTheEnginesRefusalOfItsRegistration(t *testing.T) {
	// Arrange
	link := engineAt(t, func(w http.ResponseWriter, r *http.Request) {
		req, _ := agenthost.Read(agenthost.NewReader(r.Body))
		refused := agenthost.New(agenthost.TypeError, nil, agenthost.Error{Kind: agenthost.KindInvalid, Text: "no name\nno model"})
		refused.Re = req.ID
		answer(w, refused)
	})
	manifest, secrets := testManifest("1")

	// Act
	err := serve(t.Context(), link, manifest, secrets, echo)

	// Assert
	require.ErrorIs(t, err, ErrInvalid)
	require.ErrorContains(t, err, "the engine refused the agent host:\nno name\nno model")
}

func TestServeRunsEachStreamItIsAskedForAndEndsOnceReplacedAndDrained(t *testing.T) {
	// Arrange
	attached, replaced := make(chan agenthost.Attach, 1), make(chan struct{})
	echoes := make(chan agenthost.Envelope, 2)
	hello := agenthost.New("hello", map[string]string{}, struct{}{})
	link := engineAt(t, func(w http.ResponseWriter, r *http.Request) {
		first, _ := agenthost.Read(agenthost.NewReader(r.Body))
		if r.URL.Path == agenthost.PathRegister {
			registered := agenthost.New(agenthost.TypeResult, nil, agenthost.Registered{Digest: "d"})
			registered.Re = first.ID
			answer(w, registered)
			send(w, agenthost.New(agenthost.TypeWork, nil, agenthost.Work{Endpoint: agenthost.EndpointCall, Ticket: "t1"}))
			<-replaced
			send(w, agenthost.New(agenthost.TypeReplaced, nil, struct{}{}))
			<-r.Context().Done()
			return
		}
		var a agenthost.Attach
		_ = first.Decode(&a)
		attached <- a
		answer(w, hello)
		e, _ := agenthost.Read(agenthost.NewReader(r.Body))
		echoes <- e
		close(replaced)
		send(w, hello)
		e, _ = agenthost.Read(agenthost.NewReader(r.Body))
		echoes <- e
	})
	manifest, secrets := testManifest("1")

	// Act
	err := serve(t.Context(), link, manifest, secrets, echo)

	// Assert
	require.ErrorIs(t, err, ErrReplaced)
	require.Equal(t, agenthost.Attach{Ticket: "t1"}, <-attached)
	require.Equal(t, hello, <-echoes)
	require.Equal(t, hello, <-echoes)
}

func TestServeRegistersAgainOnceItsRegistrationEnds(t *testing.T) {
	for name, ended := range map[string]func(w http.ResponseWriter, registered agenthost.Envelope){
		"the engine hung up": func(w http.ResponseWriter, registered agenthost.Envelope) { answer(w, registered) },
		"the engine answered register with no result": func(w http.ResponseWriter, _ agenthost.Envelope) {
			answer(w, agenthost.New("teleport", nil, struct{}{}))
		},
		"the engine sent a frame the control stream cannot take": func(w http.ResponseWriter, registered agenthost.Envelope) {
			answer(w, registered)
			send(w, agenthost.New("teleport", nil, struct{}{}))
		},
	} {
		t.Run(name, func(t *testing.T) {
			// Arrange
			registers := make(chan agenthost.Register, 2)
			link := engineAt(t, func(w http.ResponseWriter, r *http.Request) {
				first, _ := agenthost.Read(agenthost.NewReader(r.Body))
				var req agenthost.Register
				_ = first.Decode(&req)
				select {
				case registers <- req:
				case <-r.Context().Done():
					return
				}
				registered := agenthost.New(agenthost.TypeResult, nil, agenthost.Registered{Digest: agenthost.Digest(req.Manifest)})
				registered.Re = first.ID
				ended(w, registered)
			})
			manifest, secrets := testManifest("1")
			ctx, cancel := context.WithCancel(t.Context())
			served := make(chan error, 1)
			go func() { served <- serve(ctx, link, manifest, secrets, echo) }()

			// Act
			first := <-registers
			again := <-registers
			cancel()

			// Assert
			require.Equal(t, first, again)
			require.ErrorIs(t, <-served, context.Canceled)
		})
	}
}

func TestServeAnswersEachStreamWithTheAgentHostsToolsMiddlewareAndHooks(t *testing.T) {
	// Arrange
	ping := NewTool(ToolConfig{Name: "ping", Middleware: []Middleware{AskPermission}, Handler: func() (string, error) { return "pong", nil }})
	b := AgentHost{
		Name: "acme", Models: []ModelProfile{{Name: "main", Kind: "openai", APIKey: "sk", Model: "gpt"}}, Tools: []*Tool{ping},
		Agents:    []HostedAgent{{Name: "support", Model: "main", Tools: []string{"ping"}}},
		Authorize: func(context.Context, Authorization) (Decision, error) { return Decision{Allow: true}, nil },
	}
	answered := make(chan string, 3)
	link := engineAt(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = agenthost.Read(agenthost.NewReader(r.Body))
		var request agenthost.Envelope
		switch r.URL.Path {
		case agenthost.PathRegister:
			answer(w, agenthost.New(agenthost.TypeResult, nil, agenthost.Registered{}))
			for _, endpoint := range []agenthost.Endpoint{agenthost.EndpointCall, agenthost.EndpointMiddleware, agenthost.EndpointHost} {
				send(w, agenthost.New(agenthost.TypeWork, nil, agenthost.Work{Endpoint: endpoint, Ticket: string(endpoint)}))
			}
			<-r.Context().Done()
			return
		case agenthost.EndpointCall.Path():
			request = agenthost.New(agenthost.TypeOpen, nil, agenthost.Open{Call: agenthost.Call{ID: "c1", Tool: "ping", Arguments: "{}"}})
		case agenthost.EndpointMiddleware.Path():
			request = agenthost.New(agenthost.TypeBefore, nil, agenthost.Invocation{Tool: "ping", CallID: "c1", Arguments: "{}"})
		case agenthost.EndpointHost.Path():
			request = agenthost.New(agenthost.TypeAuthorize, nil, agenthost.Authorize{Caller: agenthost.Caller{Subject: "ops"}, Action: "prompt"})
		}
		request.ID = 1
		answer(w, request)
		reply, _ := agenthost.Read(agenthost.NewReader(r.Body))
		if reply.Type == agenthost.TypeEnd {
			logged := agenthost.New(agenthost.TypeResult, nil, agenthost.Logged{})
			logged.Re = reply.ID
			send(w, logged)
		}
		answered <- r.URL.Path + " " + string(reply.Body)
	})
	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() { served <- Serve(ctx, link, b) }()

	// Act
	got := []string{<-answered, <-answered, <-answered}
	cancel()

	// Assert
	require.ElementsMatch(t, []string{
		agenthost.EndpointCall.Path() + ` {"output":"pong"}`,
		agenthost.EndpointMiddleware.Path() + ` {"instructions":[{"kind":"ask"}]}`,
		agenthost.EndpointHost.Path() + ` {"allow":true}`,
	}, got)
	require.ErrorIs(t, <-served, context.Canceled)
}

func TestManifestCarriesEachRetryAndKeepsMCPHeadersInTheSecrets(t *testing.T) {
	// Arrange
	crm := session.MCPServer{Name: "crm", URL: "https://crm.example/mcp", Headers: []session.MCPHeader{{Name: "X-Key", Value: "secret"}}}
	b := AgentHost{
		Name:   "acme",
		Models: []ModelProfile{{Name: "main", Kind: "openai", APIKey: "sk", Model: "gpt", Retry: &Retry{Attempts: 2}}},
		MCP:    []HostedMCP{{Server: crm, Retry: &Retry{Attempts: 3}}},
		Agents: []HostedAgent{{Name: "support", Model: "main", MCP: []string{"crm"}}},
	}

	// Act
	m, s, _, err := b.manifest(t.Context())

	// Assert
	require.NoError(t, err)
	require.Equal(t, 2, m.Models[0].Retry.Attempts)
	require.Equal(t, agenthost.MCP{Server: agenthost.MCPServer{Name: "crm", URL: "https://crm.example/mcp"}, Retry: &agenthost.Retry{Attempts: 3}}, m.MCP[0])
	require.Equal(t, map[string]agenthost.MCPSecrets{"crm": {Headers: map[string]string{"X-Key": "secret"}}}, s.MCP)
}

func TestServeRefusesAConfigurationItCannotServeWithEveryFailure(t *testing.T) {
	shell := NewTool(ToolConfig{Name: "shell", Sandbox: true, Handler: func() (string, error) { return "", nil }})
	link := Link{URL: "https://engine:7443", TLS: &tls.Config{}}
	notDir := filepath.Join(t.TempDir(), "skills")
	require.NoError(t, os.WriteFile(notDir, nil, 0o600))
	for name, tc := range map[string]struct {
		link Link
		host AgentHost
		is   error
		want []string
	}{
		"a link with no https URL": {Link{URL: "engine:7443"}, AgentHost{}, ErrInvalid, []string{
			`Link.URL "engine:7443" is not the engine's https://host:port`,
		}},
		"skills that cannot be listed": {link, AgentHost{Skills: skills.Dir{Root: notDir}}, syscall.ENOTDIR, []string{
			"tacklr: AgentHost.Skills cannot list the skills",
		}},
		"an agent host the engine would refuse": {link, AgentHost{
			Tools:  []*Tool{shell},
			Agents: []HostedAgent{{Name: "support", Model: "main", Tools: []string{"shell"}, BuiltinsDisabled: []string{"teleport"}}},
		}, ErrInvalid, []string{
			`agent "support" (agents[0]): disabled built-in "teleport" is no built-in tool or group`,
			"the agent host has no name: give it one",
			`agent "support" (agents[0]): model profile "main" is none of the agent host's`,
			`tool "shell" (tools[0]) uses the sandbox, but the agent host has none: give it a sandbox supervisor`,
		}},
	} {
		t.Run(name, func(t *testing.T) {
			// Act
			err := Serve(t.Context(), tc.link, tc.host)

			// Assert
			require.ErrorIs(t, err, tc.is)
			for _, want := range tc.want {
				require.ErrorContains(t, err, want)
			}
		})
	}
}

// called is the output, or the error text, of a call tc of b's built-in
// tool, served as b serves it on the default agent, all its built-ins but
// the plan's on, and the body of each hook request it sent, by type, to
// an engine that runs each side effect, stops one whose attempt failed
// with its error, answers each hook of answers with its answer, an
// *agenthost.Error as an error, and each other with an empty result.
func called(t *testing.T, b AgentHost, tc message.ToolCall, answers map[string]any) (string, map[string]string) {
	t.Helper()
	b.Agents = []HostedAgent{{Name: "support", Default: true, Model: "main", BuiltinsDisabled: []string{"plan"}}}
	_, _, tools := manifestOf(t, b)
	sent := map[string]string{}
	end := endOf(t, tools[tc.Name], tc.Arguments, nil, func(e agenthost.Envelope) (any, *agenthost.Error) {
		sent[e.Type] = string(e.Body)
		switch answer := answers[e.Type]; {
		case e.Type == agenthost.TypeEffectBegin:
			return agenthost.EffectStart{Go: &agenthost.Go{StableKey: "c1/effect"}}, nil
		case e.Type == agenthost.TypeEffectFail:
			return agenthost.Verdict{Verdict: agenthost.VerdictStop}, nil
		case answer == nil:
			return struct{}{}, nil
		default:
			failed, _ := answer.(*agenthost.Error)
			return answer, failed
		}
	})
	if end.Error != nil {
		return end.Error.Text, sent
	}
	return end.Output, sent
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
	sandbox := sandboxOf(t)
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
		Sandbox: sandbox,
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
	var prompt string
	for _, s := range m.Agents[0].Prompt {
		prompt += s.Text + "\n"
	}
	require.Contains(t, prompt, "Be brief.")
	require.Contains(t, prompt, " - auditor\n - researcher: Digs.\n")
	require.Contains(t, prompt, "research: Research carefully")
	require.Contains(t, tools["save"].def.Description, "- note: A note. Fields: tone (string, required, one of dry|warm) How it reads.; draft (boolean).")
	require.Contains(t, tools["link"].def.Description, "- about (note → any): What a note is about.")
	require.Equal(t, &agenthost.EmbedderSecrets{Endpoint: "http://embed", APIKey: "ek"}, s.Brain.Embedder)
	require.Equal(t, []any{"note"}, tools["save"].def.Schema["properties"].(map[string]any)["kind"].(map[string]any)["enum"])
	require.True(t, m.Tools[slices.IndexFunc(m.Tools, func(t agenthost.Tool) bool { return t.Name == "run_command" })].Sandbox)
	require.True(t, m.Sandbox)
	require.Equal(t, &agenthost.SandboxSecrets{
		Supervisors: []agenthost.SandboxServer{agenthost.SandboxServer(sandbox.Supervisor)},
		Gateway:     agenthost.SandboxServer(sandbox.Gateway),
	}, s.Sandbox)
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
		Sandbox: sandboxOf(t),
		Agents:  []HostedAgent{{Name: "support", Default: true, Model: "main", Tools: []string{"shell"}, BuiltinsDisabled: []string{"run_command"}}},
	}

	// Act
	m, _, _ := manifestOf(t, b)

	// Assert
	var sandboxed []string
	for _, tool := range m.Tools {
		if tool.Sandbox {
			sandboxed = append(sandboxed, tool.Name)
		}
	}
	require.Equal(t, []string{"shell"}, sandboxed)
}

func TestManifestNamesItsFilesystemsAndTheMountsOfEachSession(t *testing.T) {
	// Arrange
	notes := mount.Binding{Provider: mount.ProviderHost, Params: map[string]string{mount.ParamName: "notes", mount.ParamFilesystem: "notes"}}
	b := AgentHost{
		Filesystems: map[string]vfs.Open{"notes": vfs.Local(t.TempDir()), "archive": vfs.Local(t.TempDir())},
		Agents:      []HostedAgent{{Name: "support", Default: true, Model: "main", Mounts: []mount.Binding{notes}}},
		Specialists: []HostedSpecialist{{Name: "researcher", Model: "main", Mounts: []mount.Binding{notes}}},
	}

	// Act
	m, _, _ := manifestOf(t, b)

	// Assert
	require.Equal(t, []string{"archive", "notes"}, m.HostHooks.Filesystems)
	require.Equal(t, []mount.Binding{notes}, m.Agents[0].Mounts)
	require.Equal(t, []mount.Binding{notes}, m.Specialists[0].Mounts)
}

// sandboxOf is a sandbox supervisor with a CA and a client certificate.
func sandboxOf(t *testing.T) *Sandbox {
	t.Helper()
	ca := tlstest.NewAuthority(t)
	cert, key := ca.ClientPEM(t)
	return &Sandbox{
		Supervisor: SandboxServer{Address: "supervisor:7443", CA: ca.PEM(), Cert: cert, Key: key},
		Gateway:    SandboxServer{Address: "gateway:7443", CA: ca.PEM(), Cert: cert, Key: key},
	}
}
