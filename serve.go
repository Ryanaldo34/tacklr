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
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/builtins"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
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

// AgentHost is what an agent host serves its engine (Serve): its name and version,
// the model profiles its agents run on, its tools, the MCP servers the
// engine connects for its agents, its agents and specialists, and the
// source of its users' credentials, which its tools read in process
// (Attempt.Credential). The middleware of its tools and MCP servers runs
// in the agent host.
type AgentHost struct {
	Name, Version string
	Models        []ModelProfile
	Tools         []*Tool
	MCP           []HostedMCP
	Agents        []HostedAgent
	Specialists   []HostedSpecialist
	// Credentials is the agent host's source of its users' credentials, by the
	// id of a session tree's root. Nil has none: a side effect that reads
	// one finds it expired.
	Credentials credential.Credentials
}

// ModelProfile is a model the agent host's agents run on, by Name: the
// provider of Kind (anthropic or openai) at Endpoint with APIKey, the
// provider's model id, and its context window in tokens (zero: the
// model's).
type ModelProfile struct {
	Name, Kind, Endpoint, APIKey, Model string
	Window                              int
}

// HostedMCP is an MCP server the engine connects for the agent host's agents
// that list it: the server, whose static headers are secrets; how a call
// of each of its tools, one side effect, runs again when it fails (nil:
// once).
type HostedMCP struct {
	Server session.MCPServer
	Retry  *Retry
}

// HostedAgent is an agent of an agent host: the model profile it runs on, the
// qualified names of the agent host's tools it calls, the names of the MCP
// servers it connects and of the specialists it may spawn, and whether it
// is the agent a session runs when it names none.
type HostedAgent struct {
	Name        string
	Default     bool
	Model       string
	Tools       []string
	MCP         []string
	Specialists []string
}

// HostedSpecialist is a specialist of an agent host, which an agent or another
// specialist spawns as a child session: what it does, for the model that
// spawns it, the model profile it runs on, its instructions, the qualified
// names of the agent host's tools it calls, and the names of the specialists
// it may spawn in turn.
type HostedSpecialist struct {
	Name, Description, Model, Instructions string
	Tools, Specialists                     []string
}

// Serve registers b with the engine at link and runs the calls of b's
// tools the engine sends, until ctx ends: each in the agent host's process,
// with its state, side effects and jobs as the engine's hooks. When the
// registration hangs up, or cannot be made, it waits link's backoff and
// registers again. It returns ctx's error when ctx ends, an error that is
// ErrInvalid listing every failure for a b the engine would refuse, or
// that it refused, and ErrReplaced once a newer registration replaced this
// one and its calls ended.
func Serve(ctx context.Context, link Link, b AgentHost) error {
	manifest, secrets, err := b.manifest()
	if err != nil {
		return err
	}
	tools := map[string]*Tool{}
	for _, t := range b.Tools {
		tools[t.qualifiedName()] = t
	}
	return serve(ctx, link, manifest, secrets, func(ctx context.Context, work agenthost.Work, s *hostStream) {
		switch work.Endpoint {
		case agenthost.EndpointCall:
			serveCall(ctx, tools, b.Credentials, s)
		case agenthost.EndpointMiddleware:
			serveMiddleware(ctx, tools, s)
		}
	})
}

// manifest is b's manifest and secrets. It fails with ErrInvalid listing
// every failure the engine would refuse b for, and a tool named as a
// built-in.
func (b AgentHost) manifest() (agenthost.Manifest, agenthost.Secrets, error) {
	m := agenthost.Manifest{AgentHost: agenthost.Info{Name: b.Name, Version: b.Version}}
	s := agenthost.Secrets{Providers: map[string]agenthost.Provider{}, MCP: map[string]agenthost.MCPSecrets{}}
	for _, p := range b.Models {
		m.Models = append(m.Models, agenthost.Model{Name: p.Name, Provider: p.Name, Model: p.Model, Window: p.Window})
		s.Providers[p.Name] = agenthost.Provider{Kind: p.Kind, Endpoint: p.Endpoint, APIKey: p.APIKey}
	}
	builtin := builtins.Load().Tools
	var errs []error
	for _, t := range b.Tools {
		if _, ok := builtin[t.qualifiedName()]; ok {
			errs = append(errs, fmt.Errorf("tool %s has a built-in's name: disable the built-in and name yours apart", t.qualifiedName()))
		}
		m.Tools = append(m.Tools, agenthost.Tool{
			Name: t.name, Namespace: t.namespace, Title: t.displayName, Description: t.description,
			Category: string(t.category), Access: accessNames(t.access), TimeoutMS: ms(t.timeout),
			Parallel: !t.alone, Strict: t.strict, Schema: t.parameters, Middleware: wireMiddleware(t.middleware),
		})
	}
	for _, server := range b.MCP {
		srv := server.Server
		entry := agenthost.MCP{Server: agenthost.MCPServer{Name: srv.Name, Type: srv.Type, Command: srv.Command, Args: srv.Args, Env: srv.Env, URL: srv.URL, Credential: srv.Credential}}
		if server.Retry != nil {
			retry := wireRetry(*server.Retry)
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
	for _, a := range b.Agents {
		m.Agents = append(m.Agents, agenthost.Agent{Name: a.Name, Default: a.Default, Model: a.Model, Tools: a.Tools, MCP: a.MCP, Specialists: a.Specialists})
	}
	for _, sp := range b.Specialists {
		prompt := []agenthost.Section{{Name: "role", Text: sp.Instructions}}
		m.Specialists = append(m.Specialists, agenthost.Specialist{Name: sp.Name, Description: sp.Description, Model: sp.Model, Prompt: prompt, Tools: sp.Tools, Specialists: sp.Specialists})
	}
	if err := errors.Join(append(errs, agenthost.Validate(m, s))...); err != nil {
		return m, s, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return m, s, nil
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
	res, send, err := open(control, client, url+agenthost.PathRegister, agenthost.New(agenthost.TypeRegister, telemetry.Inject(ctx), agenthost.Register{Protocol: agenthost.Protocol, Manifest: manifest, Secrets: secrets}))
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
