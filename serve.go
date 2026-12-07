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
	"github.com/ryanaldo34/tacklr/internal/wire/bundle"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// ErrReplaced is the error a bundle's serve loop ends with once a newer
// registration replaced its own and its open streams ended. The bundle does
// not register again: the container platform starts the bundle that ends.
var ErrReplaced = errors.New("tacklr: a newer registration replaced the bundle")

// maxBackoff is the longest wait before a bundle registers again.
const maxBackoff = 30 * time.Second

// pingTimeout is how long a bundle's connection to its engine may go
// without a frame before the bundle sends an HTTP/2 PING, and how long it
// then waits for the answer before it treats the connection as lost.
const pingTimeout = 15 * time.Second

// Link is how a bundle reaches its engine.
type Link struct {
	// URL is the engine's base URL, https://host:port.
	URL string
	// TLS has the bundle's client certificate, and the roots and server
	// name that verify the engine. The bundle requires TLS 1.3.
	TLS *tls.Config
	// Backoff is how long the bundle waits before it registers again after
	// its registration hung up or could not be made; it doubles after each
	// further failure, up to 30 seconds. Zero waits a second.
	Backoff time.Duration
}

// Bundle is what a bundle serves its engine (Serve): its name and version,
// the model profiles its agents run on, its tools, its agents, and the
// source of its users' credentials, which its tools read in process
// (Attempt.Credential).
type Bundle struct {
	Name, Version string
	Models        []ModelProfile
	Tools         []*Tool
	Agents        []BundleAgent
	// Credentials is the bundle's source of its users' credentials, by the
	// id of a session tree's root. Nil has none: a side effect that reads
	// one finds it expired.
	Credentials credential.Credentials
}

// ModelProfile is a model the bundle's agents run on, by Name: the
// provider of Kind (anthropic or openai) at Endpoint with APIKey, the
// provider's model id, and its context window in tokens (zero: the
// model's).
type ModelProfile struct {
	Name, Kind, Endpoint, APIKey, Model string
	Window                              int
}

// BundleAgent is an agent of a bundle: the model profile it runs on, the
// qualified names of the bundle's tools it calls, and whether it is the
// agent a session runs when it names none.
type BundleAgent struct {
	Name    string
	Default bool
	Model   string
	Tools   []string
}

// Serve registers b with the engine at link and runs the calls of b's
// tools the engine sends, until ctx ends: each in the bundle's process,
// with its state, side effects and jobs as the engine's hooks. When the
// registration hangs up, or cannot be made, it waits link's backoff and
// registers again. It returns ctx's error when ctx ends, an error that is
// ErrInvalid listing every failure for a b the engine would refuse, or
// that it refused, and ErrReplaced once a newer registration replaced this
// one and its calls ended.
func Serve(ctx context.Context, link Link, b Bundle) error {
	manifest, secrets, err := b.manifest()
	if err != nil {
		return err
	}
	tools := map[string]*Tool{}
	for _, t := range b.Tools {
		tools[t.qualifiedName()] = t
	}
	return serve(ctx, link, manifest, secrets, func(ctx context.Context, work bundle.Work, s *bundleStream) {
		if work.Endpoint == bundle.EndpointCall {
			serveCall(ctx, tools, b.Credentials, s)
		}
	})
}

// manifest is b's manifest and secrets. It fails with ErrInvalid listing
// every failure the engine would refuse b for, and a tool named as a
// built-in.
func (b Bundle) manifest() (bundle.Manifest, bundle.Secrets, error) {
	m := bundle.Manifest{Bundle: bundle.Info{Name: b.Name, Version: b.Version}}
	s := bundle.Secrets{Providers: map[string]bundle.Provider{}}
	for _, p := range b.Models {
		m.Models = append(m.Models, bundle.Model{Name: p.Name, Provider: p.Name, Model: p.Model, Window: p.Window})
		s.Providers[p.Name] = bundle.Provider{Kind: p.Kind, Endpoint: p.Endpoint, APIKey: p.APIKey}
	}
	builtin := builtins.Load().Tools
	var errs []error
	for _, t := range b.Tools {
		if _, ok := builtin[t.qualifiedName()]; ok {
			errs = append(errs, fmt.Errorf("tool %s has a built-in's name: disable the built-in and name yours apart", t.qualifiedName()))
		}
		m.Tools = append(m.Tools, bundle.Tool{
			Name: t.name, Namespace: t.namespace, Title: t.displayName, Description: t.description,
			Category: string(t.category), Access: accessNames(t.access), TimeoutMS: ms(t.timeout),
			Parallel: !t.alone, Strict: t.strict, Schema: t.parameters,
		})
	}
	for _, a := range b.Agents {
		m.Agents = append(m.Agents, bundle.Agent{Name: a.Name, Default: a.Default, Model: a.Model, Tools: a.Tools})
	}
	if err := errors.Join(append(errs, bundle.Validate(m, s))...); err != nil {
		return m, s, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return m, s, nil
}

// workHandler runs a stream the engine asked for with work, once the
// bundle attached to it. The stream ends when the handler returns, and ctx
// ends when the engine resets it.
type workHandler func(ctx context.Context, work bundle.Work, stream *bundleStream)

// bundleStream is the bundle's side of a stream it attached to.
type bundleStream struct {
	send *io.PipeWriter
	body io.Reader
}

// Send sends e to the engine.
func (s *bundleStream) Send(e bundle.Envelope) error {
	return bundle.Write(s.send, e)
}

// Recv reads the engine's next envelope.
func (s *bundleStream) Recv() (bundle.Envelope, error) {
	return bundle.Read(s.body)
}

// serve registers manifest and secrets with the engine at link and runs
// handle on every stream the engine asks for, until ctx ends. When the
// registration hangs up, or cannot be made, serve waits link's backoff and
// registers again. It returns ctx's error when ctx ends, an error that is
// ErrInvalid listing every failure the engine found when it refuses the
// registration, and ErrReplaced once a newer registration replaced this one
// and its streams ended.
func serve(ctx context.Context, link Link, manifest bundle.Manifest, secrets bundle.Secrets, handle workHandler) error {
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
		registered, err := register(ctx, client, link.URL, manifest.Bundle.Name, raw, secrets, handle)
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
		slog.WarnContext(ctx, "the bundle's registration ended; registering again", "area", telemetry.AreaBundle, "backoff", wait, "error", err)
		wait = min(2*wait, maxBackoff)
	}
}

// register makes one registration of the bundle name at url and serves it
// until it ends: it attaches a stream for each work notification, and on
// replaced waits for its streams to end. It reports whether the engine
// installed the registration, and returns why it ended.
func register(ctx context.Context, client *http.Client, url, name string, manifest []byte, secrets bundle.Secrets, handle workHandler) (bool, error) {
	ctx, span := telemetry.Tracer().Start(ctx, telemetry.SpanRegister, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String(telemetry.AttrBundleName, name)))
	control, cancel := context.WithCancel(ctx)
	defer cancel()
	var streams sync.WaitGroup
	defer streams.Wait()
	res, send, err := open(control, client, url+bundle.PathRegister, bundle.New(bundle.TypeRegister, telemetry.Inject(ctx), bundle.Register{Protocol: bundle.Protocol, Manifest: manifest, Secrets: secrets}))
	if err != nil {
		span.SetStatus(codes.Error, telemetry.OutcomeError)
		span.End()
		return false, err
	}
	defer res.Body.Close()
	defer send.Close()
	answer, err := bundle.Read(res.Body)
	var registered bundle.Registered
	var refused bundle.Error
	switch {
	case err != nil:
	case answer.Type == bundle.TypeResult && answer.Decode(&registered) == nil:
	case answer.Type == bundle.TypeError && answer.Decode(&refused) == nil:
		err = fmt.Errorf("%w: the engine refused the bundle:\n%s", ErrInvalid, refused.Text)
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
	slog.InfoContext(ctx, "the bundle is registered", "area", telemetry.AreaBundle, "digest", registered.Digest, "local_digest", bundle.Digest(manifest))
	for {
		e, err := bundle.Read(res.Body)
		var work bundle.Work
		switch {
		case err != nil:
			return true, err
		case e.Type == bundle.TypeWork && e.Decode(&work) == nil:
			streams.Go(func() { attach(telemetry.Carrier(e.Trace).Context(ctx), client, url, work, handle) })
		case e.Type == bundle.TypeReplaced:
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
func attach(ctx context.Context, client *http.Client, url string, work bundle.Work, handle workHandler) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	res, send, err := open(ctx, client, url+work.Endpoint.Path(), bundle.New(bundle.TypeAttach, telemetry.Inject(ctx), bundle.Attach{Ticket: work.Ticket}))
	if err != nil {
		slog.WarnContext(ctx, "the bundle could not attach a stream", "area", telemetry.AreaBundle, "endpoint", work.Endpoint, "error", err)
		return
	}
	defer res.Body.Close()
	defer send.Close()
	handle(ctx, work, &bundleStream{send: send, body: res.Body})
}

// open opens a stream at url whose first frame is first, and returns the
// engine's answer and the writer of the rest of the stream, which ctx's
// end closes, so the stream ends with ctx. It fails with
// the request's error, or when the engine answers with a status other than
// 200.
func open(ctx context.Context, client *http.Client, url string, first bundle.Envelope) (*http.Response, *io.PipeWriter, error) {
	var head bytes.Buffer
	if err := bundle.Write(&head, first); err != nil {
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
