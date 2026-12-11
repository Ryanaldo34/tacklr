package tacklr

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/builtins"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/skills"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/telemetry/credtrace"
)

// ErrReplaced is the error an agent host's serve loop ends with once a newer
// registration replaced its own and its open streams ended. The agent host does
// not register again: the container platform starts the agent host that ends.
var ErrReplaced = errors.New("tacklr: a newer registration replaced the agent host")

// maxBackoff is the longest wait before an agent host registers again.
const maxBackoff = 30 * time.Second

// pingTimeout is how long an agent host's connection to its engine may go
// without a frame before the agent host sends an HTTP/2 PING, and how long it
// then waits for the answer before it treats the connection as lost.
const pingTimeout = 15 * time.Second

// Link is how an agent host reaches its engine.
type Link struct {
	// URL is the engine's base URL, https://host:port.
	URL string
	// TLS has the agent host's client certificate, and the roots and server
	// name that verify the engine. The agent host requires TLS 1.3.
	TLS *tls.Config
	// Backoff is how long the agent host waits before it registers again after
	// its registration hung up or could not be made; it doubles after each
	// further failure, up to 30 seconds. Zero waits a second.
	Backoff time.Duration
}

// AgentHost is what an agent host serves its engine (Serve): its name and
// version, the model profiles its agents run on, its tools, the MCP
// servers the engine connects for its agents, its agents and specialists,
// its knowledge, sandbox, Exa client and skills, which turn on the
// built-ins that need them, and its host hooks: the source of its users'
// credentials, which its tools read in process (Attempt.Credential) and
// the engine asks for the credentials it uses itself, the scope of a
// session's knowledge, and who may call the engine's host API. The
// middleware of its tools runs in the agent host.
//
// Every agent and specialist has the built-in tools (protocol/builtins.json)
// unless it disables them: ask_user, the plan tools, list_children and
// cancel_child; spawn_specialist when it may spawn specialists; the
// knowledge tools with Knowledge (save with its write kinds, link with its
// graph); run_command with Sandbox; web_search and web_fetch with Exa; and
// read_skill with skills. Its system prompt is the built-ins' sections,
// with its instructions.
type AgentHost struct {
	Name, Version string
	Models        []ModelProfile
	Tools         []*Tool
	MCP           []HostedMCP
	Agents        []HostedAgent
	Specialists   []HostedSpecialist
	// Knowledge is the agent host's brain; nil: none.
	Knowledge *Knowledge
	// Sandbox is the sandbox supervisors run_command's scripts run on; nil:
	// none.
	Sandbox *Sandbox
	// Exa is the client web_search and web_fetch call; nil: no web tools.
	Exa *Exa
	// Skills is where the agents' skills come from: the system prompt
	// lists each skill's name and description, and read_skill reads one.
	// Nil: none.
	Skills skills.Provider
	// Credentials is the agent host's source of its users' credentials, by
	// the id of a session tree's root: its tools' side effects read them,
	// and the engine asks it for the ones it uses (an MCP server's
	// connect, a sandbox folder's open) and never keeps them. Nil has
	// none: every read finds the credential expired.
	Credentials credential.Credentials
	// Scope is the knowledge scope of a session: the engine asks it at
	// the first step of each of the session's turns and logs it, and the
	// turn's knowledge tools, its jobs, a replay of them and the close's
	// forget use it. Its error stops the step, which runs again. Nil is
	// Knowledge's Namespace and Principals.
	Scope func(ctx context.Context, s ScopeRequest) (KnowledgeScope, error)
	// Authorize decides whether a caller of the engine's host API may
	// take its action; its error is a request the engine cannot decide
	// now. Nil admits every caller its mTLS verifies.
	Authorize func(ctx context.Context, a Authorization) (Decision, error)
}

// ModelProfile is a model the agent host's agents run on, by Name: the
// provider of Kind (anthropic or openai) at Endpoint with APIKey, the
// provider's model id, its context window in tokens (zero: the model's),
// the settings of its requests, and how a request, and a count of its
// tokens, runs again when it fails (nil: 3 attempts).
type ModelProfile struct {
	Name, Kind, Endpoint, APIKey, Model string
	Window                              int
	// MaxTokens limits each response of an anthropic model (zero:
	// 64,000).
	MaxTokens int
	// Effort is an anthropic model's effort: low, medium, high, xhigh or
	// max (empty: the model's default).
	Effort string
	// ReasoningLevel is an openai model's reasoning effort: low, medium
	// or high (empty: none sent).
	ReasoningLevel string
	// ReasoningSummary is an openai model's reasoning summary: auto,
	// concise or detailed (empty: auto when ReasoningLevel is set).
	ReasoningSummary string
	// ProviderOnly pins an openai model's OpenRouter routing to these
	// provider slugs, with fallbacks off.
	ProviderOnly []string
	Retry        *Retry
}

// HostedMCP is an MCP server the engine connects for the agent host's agents
// that list it: the server, whose static headers are secrets; how a call
// of each of its tools, one side effect, runs again when it fails (nil:
// once).
type HostedMCP struct {
	Server session.MCPServer
	Retry  *Retry
}

// HostedAgent is an agent of an agent host: the model profile it runs on,
// its instructions, the qualified names of the agent host's tools it calls,
// the names of the MCP servers it connects and of the specialists it may
// spawn, the built-in tools and groups it turns off, and whether it is
// the agent a session runs when it names none.
type HostedAgent struct {
	Name             string
	Default          bool
	Model            string
	Instructions     string
	Tools            []string
	MCP              []string
	Specialists      []string
	BuiltinsDisabled []string
}

// HostedSpecialist is a specialist of an agent host, which an agent or another
// specialist spawns as a child session: what it does, for the model that
// spawns it, the model profile it runs on, its instructions, the qualified
// names of the agent host's tools it calls, the names of the specialists
// it may spawn in turn, and the built-in tools and groups it turns off.
type HostedSpecialist struct {
	Name, Description, Model, Instructions string
	Tools, Specialists, BuiltinsDisabled   []string
}

// Knowledge is an agent host's brain: its store and graph (nil: none),
// by kind (memory or postgres; memory or helixgraph) and DSN, its
// embedder, the scope of its sessions (Namespace and Principals), its kind
// and relation catalogs, and the kinds its agents may save (none: no
// save).
type Knowledge struct {
	Store      KnowledgeBackend
	Graph      *KnowledgeBackend
	Embedder   *KnowledgeEmbedder
	Namespace  knowledge.Namespace
	Principals []string
	Kinds      knowledge.KindCatalog
	Relations  []knowledge.RelationSpec
	WriteKinds []string
}

// KnowledgeBackend is a store or graph by its kind and its DSN.
type KnowledgeBackend struct {
	Kind, DSN string
}

// KnowledgeEmbedder is the embedding model, its vector size, and the
// OpenAI-compatible embeddings endpoint and key that serve it.
type KnowledgeEmbedder struct {
	Model            string
	Dimensions       int
	Endpoint, APIKey string
}

// Sandbox is the sandbox supervisors an agent host's scripts run on.
type Sandbox struct {
	Supervisors []SandboxSupervisor
}

// SandboxSupervisor is one sandbox supervisor: its address, the server
// name and CA that verify it, and the client certificate and key the
// engine dials it with, in PEM.
type SandboxSupervisor struct {
	Address, ServerName, CA, Cert, Key string
}

// Serve registers b with the engine at link and runs the calls of b's
// tools the engine sends, built-ins included, and its host hooks the
// engine asks, until ctx ends: each in the agent host's process, a call
// with its state, side effects, jobs, knowledge and sandbox as the
// engine's hooks. When the registration hangs up, or cannot
// be made, it waits link's backoff and registers again. It returns ctx's
// error when ctx ends, the error of b's Skills when it cannot list them,
// an error that is ErrInvalid listing every failure for a b the engine
// would refuse, or that it refused, and ErrReplaced once a newer
// registration replaced this one and its calls ended.
func Serve(ctx context.Context, link Link, b AgentHost) error {
	manifest, secrets, tools, err := b.manifest(ctx)
	if err != nil {
		return err
	}
	creds := credtrace.Credentials(b.Credentials)
	hooks := b.hostHooks(creds)
	return serve(ctx, link, manifest, secrets, func(ctx context.Context, work agenthost.Work, s *hostStream) {
		switch work.Endpoint {
		case agenthost.EndpointCall:
			serveCall(ctx, tools, creds, s)
		case agenthost.EndpointMiddleware:
			serveMiddleware(ctx, tools, s)
		case agenthost.EndpointHost:
			serveHost(ctx, hooks, s)
		}
	})
}

// manifest is b's manifest and secrets, and the tools it serves by
// qualified name, its own and the built-ins its agents and specialists
// turn on. It fails with the error of b's Skills when it cannot list them,
// and with ErrInvalid listing every failure the engine would refuse b for,
// a tool named as a built-in one of b's agents or specialists turns on
// included, and a disabled built-in that is none of builtins.json's.
func (b AgentHost) manifest(ctx context.Context) (agenthost.Manifest, agenthost.Secrets, map[string]*Tool, error) {
	m := agenthost.Manifest{AgentHost: agenthost.Info{Name: b.Name, Version: b.Version}, HostHooks: implemented(b.hostHooks(b.Credentials))}
	s := agenthost.Secrets{Providers: map[string]agenthost.Provider{}, MCP: map[string]agenthost.MCPSecrets{}}
	var catalog []skills.Summary
	if b.Skills != nil {
		var err error
		if catalog, err = b.Skills.List(ctx); err != nil {
			return m, s, nil, fmt.Errorf("tacklr: list the agent host's skills: %w", err)
		}
	}
	for _, p := range b.Models {
		model := agenthost.Model{Name: p.Name, Provider: p.Name, Model: p.Model, Window: p.Window, Settings: agenthost.Settings{
			MaxTokens: p.MaxTokens, Effort: p.Effort, ReasoningLevel: p.ReasoningLevel, ReasoningSummary: p.ReasoningSummary, ProviderOnly: p.ProviderOnly,
		}}
		if p.Retry != nil {
			retry := agenthost.RetryOf(fault.Retry(*p.Retry))
			model.Retry = &retry
		}
		m.Models = append(m.Models, model)
		s.Providers[p.Name] = agenthost.Provider{Kind: p.Kind, Endpoint: p.Endpoint, APIKey: p.APIKey}
	}
	tools := map[string]*Tool{}
	add := func(t *Tool) {
		if tools[t.qualifiedName()] == t {
			return
		}
		tools[t.qualifiedName()] = t
		m.Tools = append(m.Tools, wireTool(t))
	}
	for _, t := range b.Tools {
		add(t)
	}
	data := builtins.Load()
	builtin := b.builtinTools(data, catalog)
	var errs []error
	sessionOf := func(path, instructions string, own, specialists, disabled []string) ([]agenthost.Section, []string, bool) {
		for _, name := range disabled {
			if _, ok := data.Groups[name]; !ok && data.Tools[name].Schema == nil {
				errs = append(errs, fmt.Errorf("%s: disabled built-in %q is no built-in tool or group", path, name))
			}
		}
		names, on := sessionBuiltins(data, builtin, specialists, disabled)
		for _, name := range names {
			add(builtin[name])
		}
		spawns := slices.DeleteFunc(slices.Clone(b.Specialists), func(sp HostedSpecialist) bool { return !slices.Contains(specialists, sp.Name) })
		values := map[string]string{"instructions": instructions, "specialists": specialistList(spawns), "skills": skills.Catalog(catalog)}
		return data.Prompt(on, values), slices.Concat(own, names), slices.Contains(names, "create_plan")
	}
	for i, a := range b.Agents {
		prompt, names, lock := sessionOf(fmt.Sprintf("agents[%d]", i), a.Instructions, a.Tools, a.Specialists, a.BuiltinsDisabled)
		m.Agents = append(m.Agents, agenthost.Agent{
			Name: a.Name, Default: a.Default, Model: a.Model, Prompt: prompt, Tools: names, MCP: a.MCP,
			Specialists: a.Specialists, PlanLock: lock,
		})
	}
	for i, sp := range b.Specialists {
		prompt, names, _ := sessionOf(fmt.Sprintf("specialists[%d]", i), sp.Instructions, sp.Tools, sp.Specialists, sp.BuiltinsDisabled)
		m.Specialists = append(m.Specialists, agenthost.Specialist{Name: sp.Name, Description: sp.Description, Model: sp.Model, Prompt: prompt, Tools: names, Specialists: sp.Specialists})
	}
	for _, server := range b.MCP {
		srv := server.Server
		entry := agenthost.MCP{Server: agenthost.MCPServer{Name: srv.Name, Type: srv.Type, URL: srv.URL, Credential: srv.Credential}}
		if server.Retry != nil {
			retry := agenthost.RetryOf(fault.Retry(*server.Retry))
			entry.Retry = &retry
		}
		m.MCP = append(m.MCP, entry)
		if len(srv.Headers) > 0 {
			headers := map[string]string{}
			for _, h := range srv.Headers {
				headers[h.Name] = h.Value
			}
			s.MCP[srv.Name] = agenthost.MCPSecrets{Headers: headers}
		}
	}
	if k := b.Knowledge; k != nil {
		m.Knowledge, s.Brain = k.wire()
	}
	if m.Sandbox = slices.ContainsFunc(m.Tools, func(t agenthost.Tool) bool { return t.Sandbox }); m.Sandbox && b.Sandbox != nil {
		s.Sandbox = &agenthost.SandboxSecrets{}
		for _, sup := range b.Sandbox.Supervisors {
			s.Sandbox.Supervisors = append(s.Sandbox.Supervisors, agenthost.Supervisor(sup))
		}
	}
	if err := errors.Join(append(errs, agenthost.Validate(m, s))...); err != nil {
		return m, s, nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return m, s, tools, nil
}

// wire is k as the manifest and the secrets carry it.
func (k *Knowledge) wire() (*agenthost.Knowledge, *agenthost.BrainSecrets) {
	m := &agenthost.Knowledge{Store: agenthost.Backend{Kind: k.Store.Kind}, Namespace: k.Namespace, Principals: k.Principals, Kinds: k.Kinds, WriteKinds: k.WriteKinds}
	s := &agenthost.BrainSecrets{Store: agenthost.DSN{DSN: k.Store.DSN}}
	if g := k.Graph; g != nil {
		m.Graph, s.Graph = &agenthost.Backend{Kind: g.Kind}, &agenthost.DSN{DSN: g.DSN}
	}
	if e := k.Embedder; e != nil {
		m.Embedder, s.Embedder = &agenthost.Embedder{Model: e.Model, Dimensions: e.Dimensions}, &agenthost.EmbedderSecrets{Endpoint: e.Endpoint, APIKey: e.APIKey}
	}
	for _, r := range k.Relations {
		m.Relations = append(m.Relations, agenthost.Relation(r))
	}
	return m, s
}

// workHandler runs a stream the engine asked for with work, once the
// agent host attached to it. The stream ends when the handler returns, and ctx
// ends when the engine resets it.
type workHandler func(ctx context.Context, work agenthost.Work, stream *hostStream)

// hostStream is the agent host's side of a stream it attached to.
type hostStream struct {
	send *io.PipeWriter
	body io.Reader
}

// Send sends e to the engine.
func (s *hostStream) Send(e agenthost.Envelope) error {
	return agenthost.Write(s.send, e)
}

// Recv reads the engine's next envelope.
func (s *hostStream) Recv() (agenthost.Envelope, error) {
	return agenthost.Read(s.body)
}

// violate tells the engine, in ctx's trace, that it broke the protocol
// and why, and logs it.
func (s *hostStream) violate(ctx context.Context, text string) {
	slog.WarnContext(ctx, "the engine broke the protocol", "area", telemetry.AreaAgentHost, "violation", text)
	_ = s.Send(agenthost.New(agenthost.TypeViolation, telemetry.Inject(ctx), agenthost.Violation{Text: text}))
}

// serve registers manifest and secrets with the engine at link and runs
// handle on every stream the engine asks for, until ctx ends. When the
// registration hangs up, or cannot be made, serve waits link's backoff and
// registers again. It returns ctx's error when ctx ends, an error that is
// ErrInvalid listing every failure the engine found when it refuses the
// registration, and ErrReplaced once a newer registration replaced this one
// and its streams ended.
func serve(ctx context.Context, link Link, manifest agenthost.Manifest, secrets agenthost.Secrets, handle workHandler) error {
	raw, _ := json.Marshal(manifest)
	config := link.TLS.Clone()
	config.MinVersion = tls.VersionTLS13
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	client := &http.Client{Transport: &http.Transport{
		TLSClientConfig: config,
		Protocols:       protocols,
		HTTP2:           &http.HTTP2Config{SendPingTimeout: pingTimeout, PingTimeout: pingTimeout},
	}}
	initial := cmp.Or(link.Backoff, time.Second)
	wait := initial
	for {
		registered, err := register(ctx, client, link.URL, manifest.AgentHost.Name, raw, secrets, handle)
		switch {
		case errors.Is(err, ErrReplaced), errors.Is(err, ErrInvalid):
			return err
		case registered:
			wait = initial
		}
		pause, stop := context.WithTimeout(ctx, wait)
		<-pause.Done()
		stop()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		slog.WarnContext(ctx, "the agent host's registration ended; registering again", "area", telemetry.AreaAgentHost, "backoff", wait, "error", err)
		wait = min(2*wait, maxBackoff)
	}
}

// register makes one registration of the agent host name at url and serves it
// until it ends: it attaches a stream for each work notification, and on
// replaced waits for its streams to end. It reports whether the engine
// installed the registration, and returns why it ended.
func register(ctx context.Context, client *http.Client, url, name string, manifest []byte, secrets agenthost.Secrets, handle workHandler) (bool, error) {
	ctx, span := telemetry.Tracer().Start(ctx, telemetry.SpanRegister, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String(telemetry.AttrAgentHostName, name)))
	control, cancel := context.WithCancel(ctx)
	defer cancel()
	var streams sync.WaitGroup
	defer streams.Wait()
	req := agenthost.New(agenthost.TypeRegister, telemetry.Inject(ctx), agenthost.Register{Protocol: agenthost.Protocol, Manifest: manifest, Secrets: secrets})
	req.ID = 1
	res, send, err := open(control, client, url+agenthost.PathRegister, req)
	if err != nil {
		span.SetStatus(codes.Error, telemetry.OutcomeError)
		span.End()
		return false, err
	}
	defer res.Body.Close()
	defer send.Close()
	answer, err := agenthost.Read(res.Body)
	var registered agenthost.Registered
	var refused agenthost.Error
	switch {
	case err != nil:
	case answer.Type == agenthost.TypeResult && answer.Decode(&registered) == nil:
	case answer.Type == agenthost.TypeError && answer.Decode(&refused) == nil:
		err = fmt.Errorf("%w: the engine refused the agent host:\n%s", ErrInvalid, refused.Text)
	default:
		err = fmt.Errorf("tacklr: the engine answered register with %q", answer.Type)
	}
	if err != nil {
		span.SetAttributes(attribute.String(telemetry.AttrOutcome, telemetry.OutcomeRefused))
		span.SetStatus(codes.Error, telemetry.OutcomeRefused)
		span.End()
		return false, err
	}
	span.SetAttributes(attribute.String(telemetry.AttrOutcome, telemetry.OutcomeRegistered))
	span.End()
	slog.InfoContext(ctx, "the agent host is registered", "area", telemetry.AreaAgentHost, "digest", registered.Digest, "local_digest", agenthost.Digest(manifest))
	for {
		e, err := agenthost.Read(res.Body)
		var work agenthost.Work
		switch {
		case err != nil:
			return true, err
		case e.Type == agenthost.TypeWork && e.Decode(&work) == nil:
			streams.Go(func() { attach(telemetry.Carrier(e.Trace).Context(ctx), client, url, work, handle) })
		case e.Type == agenthost.TypeReplaced:
			streams.Wait()
			return true, ErrReplaced
		default:
			return true, fmt.Errorf("tacklr: the engine sent %q on the control stream", e.Type)
		}
	}
}

// attach opens the stream work asks for, attaches to it with work's ticket
// and runs handle on it. A stream the engine does not answer is logged and
// dropped: the engine treats the missing attach as a transport failure.
func attach(ctx context.Context, client *http.Client, url string, work agenthost.Work, handle workHandler) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	res, send, err := open(ctx, client, url+work.Endpoint.Path(), agenthost.New(agenthost.TypeAttach, telemetry.Inject(ctx), agenthost.Attach{Ticket: work.Ticket}))
	if err != nil {
		slog.WarnContext(ctx, "the agent host could not attach a stream", "area", telemetry.AreaAgentHost, "endpoint", work.Endpoint, "error", err)
		return
	}
	defer res.Body.Close()
	defer send.Close()
	handle(ctx, work, &hostStream{send: send, body: res.Body})
}

// open opens a stream at url whose first frame is first, and returns the
// engine's answer and the writer of the rest of the stream, which ctx's
// end closes, so the stream ends with ctx. It fails with
// the request's error, or when the engine answers with a status other than
// 200.
func open(ctx context.Context, client *http.Client, url string, first agenthost.Envelope) (*http.Response, *io.PipeWriter, error) {
	var head bytes.Buffer
	if err := agenthost.Write(&head, first); err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	requests, send := io.Pipe()
	context.AfterFunc(ctx, func() { _ = send.CloseWithError(context.Cause(ctx)) })
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, io.MultiReader(&head, requests))
	if err != nil {
		return nil, nil, err
	}
	res, err := client.Do(req)
	if err == nil && res.StatusCode != http.StatusOK {
		_ = res.Body.Close()
		err = fmt.Errorf("tacklr: the engine answered %s with %s", url, res.Status)
	}
	if err != nil {
		_ = send.Close()
		return nil, nil, err
	}
	return res, send, nil
}
