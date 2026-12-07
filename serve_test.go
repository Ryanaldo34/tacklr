package tacklr

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/faultproxy"
	"github.com/ryanaldo34/tacklr/internal/testtls"
	"github.com/ryanaldo34/tacklr/internal/wire/bundle"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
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
// bundle does.
func (l link) proxy(t *testing.T) *faultproxy.Proxy {
	t.Helper()
	return faultproxy.StartTLS(t, l.url, l.server, l.client)
}

// running is a bundle that serves until its test ends: streams gets each
// stream it attached, which it echoes, and served gets serve's error.
type running struct {
	streams chan *bundleStream
	served  chan error
}

func startBundle(t *testing.T, address string, config *tls.Config, manifest bundle.Manifest, secrets bundle.Secrets) running {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	b := running{streams: make(chan *bundleStream, 8), served: make(chan error, 1)}
	echo := func(_ context.Context, _ bundle.Work, s *bundleStream) {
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

func testManifest(version string) (bundle.Manifest, bundle.Secrets) {
	schema := map[string]any{"type": "object", "properties": map[string]any{}, "additionalProperties": false, "required": []any{}}
	return bundle.Manifest{
		Bundle: bundle.Info{Name: "acme-agents", Version: version},
		Models: []bundle.Model{{Name: "main", Provider: "claude", Model: "claude-opus-5-5"}},
		Tools:  []bundle.Tool{{Name: "lookup", Description: "Look up a customer", Access: []string{"read"}, Parallel: true, Strict: true, Schema: schema}},
		Agents: []bundle.Agent{{Name: "support", Default: true, Model: "main", Prompt: []bundle.Section{{Name: "role", Text: "<role>support</role>"}}, Tools: []string{"lookup"}}},
	}, bundle.Secrets{
		Providers: map[string]bundle.Provider{"claude": {Kind: "anthropic", APIKey: "sk-test"}},
	}
}

// echoed sends e on s and returns what the bundle echoed.
func echoed(t *testing.T, s *registry.Stream, e bundle.Envelope) bundle.Envelope {
	t.Helper()
	require.NoError(t, s.Send(e))
	got, err := s.Recv()
	require.NoError(t, err)
	return got
}

// attachDirectly attaches to l's engine on endpoint with ticket as a peer
// with config, and returns the engine's first answer.
func attachDirectly(t *testing.T, l link, config *tls.Config, ticket string) bundle.Envelope {
	t.Helper()
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: config, Protocols: protocols}}
	var body bytes.Buffer
	require.NoError(t, bundle.Write(&body, bundle.New(bundle.TypeAttach, nil, bundle.Attach{Ticket: ticket})))
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, l.url.String()+bundle.EndpointCall.Path(), &body)
	require.NoError(t, err)
	res, err := client.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	answer, err := bundle.Read(res.Body)
	require.NoError(t, err)
	return answer
}

// holdAttaches makes p hold each attach to the call endpoint and send its
// ticket on tickets, until the test sends on refuse whether p answers it
// with 503 instead of forwarding it.
func holdAttaches(p *faultproxy.Proxy) (tickets <-chan string, refuse chan<- bool) {
	held, decide := make(chan string, 8), make(chan bool, 8)
	p.Set(faultproxy.Rule{
		Match: func(r *http.Request) bool {
			if r.URL.Path != bundle.EndpointCall.Path() {
				return false
			}
			e, _ := bundle.Read(r.Body)
			var a bundle.Attach
			_ = e.Decode(&a)
			held <- a.Ticket
			return <-decide
		},
		Fault: faultproxy.Answer(http.StatusServiceUnavailable, "attach refused"),
	})
	return held, decide
}

func TestABundleRegistersItsManifestAndSecrets(t *testing.T) {
	l := startEngine(t, registry.Config{})
	manifest, secrets := testManifest("1")
	raw, err := json.Marshal(manifest)
	require.NoError(t, err)

	startBundle(t, l.url.String(), l.client, manifest, secrets)
	reg, err := l.registry.Current(t.Context())

	require.NoError(t, err)
	require.Equal(t, bundle.Digest(raw), reg.Digest)
	require.Equal(t, manifest, reg.Manifest)
	require.Equal(t, secrets, reg.Secrets)
}

func TestTheBundleAttachesToEachStreamTheEngineOpens(t *testing.T) {
	l := startEngine(t, registry.Config{})
	manifest, secrets := testManifest("1")
	startBundle(t, l.url.String(), l.client, manifest, secrets)
	reg, err := l.registry.Current(t.Context())
	require.NoError(t, err)
	hello := bundle.New("hello", map[string]string{}, map[string]int{"n": 1})

	stream, err := reg.Open(t.Context(), bundle.EndpointCall)
	require.NoError(t, err)
	got := echoed(t, stream, hello)

	require.Equal(t, hello, got)
}

func TestTheEngineRefusesAnInvalidManifestWithEveryFailure(t *testing.T) {
	l := startEngine(t, registry.Config{})
	manifest, secrets := testManifest("1")
	manifest.Bundle.Name = ""
	manifest.Agents[0].Model = "unknown"
	manifest.Tools = append(manifest.Tools, bundle.Tool{Name: "search", Schema: manifest.Tools[0].Schema, Builtin: "knowledge"})

	err := <-startBundle(t, l.url.String(), l.client, manifest, secrets).served

	require.ErrorIs(t, err, ErrInvalid)
	require.ErrorContains(t, err, "bundle.name is required")
	require.ErrorContains(t, err, `agents[0]: model "unknown" is none of models`)
	require.ErrorContains(t, err, "tools[1]: built-in search needs knowledge")
}

func TestALaterRegistrationReplacesTheActiveOneWhichDrains(t *testing.T) {
	l := startEngine(t, registry.Config{})
	first, secrets := testManifest("1")
	second, _ := testManifest("2")
	a := startBundle(t, l.url.String(), l.client, first, secrets)
	old, err := l.registry.Current(t.Context())
	require.NoError(t, err)
	draining, err := old.Open(t.Context(), bundle.EndpointCall)
	require.NoError(t, err)
	<-a.streams
	b := startBundle(t, l.url.String(), l.client, second, secrets)
	hello := bundle.New("hello", map[string]string{}, struct{}{})

	<-old.Done()
	latest, latestErr := l.registry.Current(t.Context())
	_, retiredErr := old.Open(t.Context(), bundle.EndpointCall)
	_, openErr := latest.Open(t.Context(), bundle.EndpointCall)
	drained := echoed(t, draining, hello)
	draining.Close()
	replacedErr := <-a.served

	require.NoError(t, latestErr)
	require.Equal(t, second, latest.Manifest)
	require.ErrorIs(t, retiredErr, registry.ErrRetired)
	require.NoError(t, openErr)
	require.NotNil(t, <-b.streams)
	require.Equal(t, hello, drained)
	require.ErrorIs(t, replacedErr, ErrReplaced)
}

func TestAHungUpRegistrationIsRemovedAndTheBundleRegistersAgain(t *testing.T) {
	l := startEngine(t, registry.Config{})
	p := l.proxy(t)
	manifest, secrets := testManifest("1")
	b := startBundle(t, p.URL(), l.client, manifest, secrets)
	old, err := l.registry.Current(t.Context())
	require.NoError(t, err)
	lost, err := old.Open(t.Context(), bundle.EndpointCall)
	require.NoError(t, err)
	<-b.streams

	p.Cut(func(r *http.Request) bool { return r.URL.Path == bundle.PathRegister })
	<-old.Done()
	_, lostErr := lost.Recv()
	sendErr := lost.Send(bundle.New("hello", nil, struct{}{}))
	again, againErr := l.registry.Current(t.Context())
	_, openErr := again.Open(t.Context(), bundle.EndpointCall)

	require.Error(t, lostErr)
	require.Error(t, sendErr)
	require.NoError(t, againErr)
	require.NotSame(t, old, again)
	require.NoError(t, openErr)
	require.NotNil(t, <-b.streams)
}

func TestATicketAttachesOnce(t *testing.T) {
	l := startEngine(t, registry.Config{})
	p := l.proxy(t)
	tickets, refuse := holdAttaches(p)
	refuse <- false
	manifest, secrets := testManifest("1")
	startBundle(t, p.URL(), l.client, manifest, secrets)
	reg, err := l.registry.Current(t.Context())
	require.NoError(t, err)
	_, err = reg.Open(t.Context(), bundle.EndpointCall)
	require.NoError(t, err)

	answer := attachDirectly(t, l, l.client, <-tickets)

	require.Equal(t, bundle.TypeViolation, answer.Type)
}

func TestATicketAttachesOnlyFromItsOwnBundle(t *testing.T) {
	l := startEngine(t, registry.Config{})
	p := l.proxy(t)
	tickets, refuse := holdAttaches(p)
	manifest, secrets := testManifest("1")
	startBundle(t, p.URL(), l.client, manifest, secrets)
	reg, err := l.registry.Current(t.Context())
	require.NoError(t, err)
	opened := make(chan error, 1)
	go func() {
		_, err := reg.Open(t.Context(), bundle.EndpointCall)
		opened <- err
	}()

	foreign := attachDirectly(t, l, testtls.ClientConfig(t, l.ca, l.ca), <-tickets)
	refuse <- false
	openErr := <-opened

	require.Equal(t, bundle.TypeViolation, foreign.Type)
	require.NoError(t, openErr)
}

func TestATicketDoesNotAttachAfterTheAttachTimeout(t *testing.T) {
	l := startEngine(t, registry.Config{AttachTimeout: 100 * time.Millisecond})
	p := l.proxy(t)
	tickets, refuse := holdAttaches(p)
	refuse <- true
	manifest, secrets := testManifest("1")
	startBundle(t, p.URL(), l.client, manifest, secrets)
	reg, err := l.registry.Current(t.Context())
	require.NoError(t, err)

	_, openErr := reg.Open(t.Context(), bundle.EndpointCall)
	expired := attachDirectly(t, l, l.client, <-tickets)

	require.ErrorContains(t, openErr, "did not attach in time")
	require.Equal(t, bundle.TypeViolation, expired.Type)
}

func TestServeRefusesABundleTheEngineWouldRefuseWithEveryFailure(t *testing.T) {
	// Arrange
	save := NewTool(ToolConfig{Name: "save", Handler: func() (string, error) { return "", nil }})
	b := Bundle{Name: "acme", Tools: []*Tool{save}, Agents: []BundleAgent{{Name: "support", Model: "main", Tools: []string{"save"}}}}

	// Act
	err := Serve(t.Context(), Link{}, b)

	// Assert
	require.ErrorIs(t, err, ErrInvalid)
	require.ErrorContains(t, err, "tool save has a built-in's name")
	require.ErrorContains(t, err, `agents[0]: model "main" is none of models`)
}

// peer registers testManifest's bundle with an engine and runs handle on
// each stream the engine opens, and is a runner of the bundle's tools for
// session s1, as its agent's harness has them.
func peer(t *testing.T, handle workHandler) *ToolRunner {
	t.Helper()
	l := startEngine(t, registry.Config{})
	return peerVia(t, l, l.url.String(), handle)
}

// peerVia is peer with l's engine, which the bundle reaches at url.
func peerVia(t *testing.T, l link, url string, handle workHandler) *ToolRunner {
	t.Helper()
	manifest, secrets := testManifest("1")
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
	return NewToolRunner(Turn{ID: "s1"}, "support", bundleTools(reg, bundle.Session{ID: "s1", Root: "s1"}))
}

// lookup runs a call of the bundle's lookup tool with r, and is its
// outcome and Logged.
func lookup(t *testing.T, r *ToolRunner) (CallOut, Logged) {
	t.Helper()
	effects := Effects{Record: func(context.Context, Effect) error { return nil }}
	out, logged, err := r.RunCall(t.Context(), State{}, nil, CallIn{Tool: message.ToolCall{ID: "c1", Name: "lookup", Arguments: "{}"}}, effects, func(session.Event) {})
	require.NoError(t, err)
	return out, logged
}

func TestACallOfAToolTheBundleDoesNotHaveIsTheUnknownToolCorrection(t *testing.T) {
	// Arrange
	r := peer(t, func(ctx context.Context, _ bundle.Work, s *bundleStream) { serveCall(ctx, nil, nil, s) })

	// Act
	out, _ := lookup(t, r)

	// Assert
	require.Equal(t, "lookup: "+errNoTool.Error(), out.Result.Content)
}

func TestABundleThatBreaksTheCallProtocolFailsTheCall(t *testing.T) {
	// Arrange
	answers := make(chan bundle.Envelope, 2)
	r := peer(t, func(_ context.Context, _ bundle.Work, s *bundleStream) {
		if _, err := s.Recv(); err != nil {
			return
		}
		bad := bundle.New(bundle.TypeStateGet, nil, "not a key")
		bad.ID = 1
		_ = s.Send(bad)
		if e, err := s.Recv(); err == nil {
			answers <- e
		}
		_ = s.Send(bundle.New("teleport", nil, struct{}{}))
		if e, err := s.Recv(); err == nil {
			answers <- e
		}
	})

	// Act
	out, _ := lookup(t, r)

	// Assert
	require.Contains(t, out.Result.Content, `protocol violation: a call cannot send "teleport"`)
	require.Equal(t, bundle.TypeError, (<-answers).Type)
	require.Equal(t, bundle.TypeViolation, (<-answers).Type)
}

func TestABundleThatBreaksTheProtocolInAJobFailsTheJob(t *testing.T) {
	// Arrange
	violation := make(chan bundle.Envelope, 1)
	r := peer(t, func(_ context.Context, _ bundle.Work, s *bundleStream) {
		request := func(typ string, body any, id uint64) {
			e := bundle.New(typ, nil, body)
			e.ID = id
			_ = s.Send(e)
			_, _ = s.Recv()
		}
		if _, err := s.Recv(); err != nil {
			return
		}
		request(bundle.TypeJobQueue, bundle.Key{Key: "ci"}, 1)
		request(bundle.TypeEnd, bundle.End{Output: "queued"}, 2)
		bad := bundle.New("teleport", nil, struct{}{})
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
	err := run(t.Context(), Effects{}, func(session.Event) {}, func(_ string, err error) error {
		ended = err
		return nil
	})

	// Assert
	require.NoError(t, err)
	require.ErrorContains(t, ended, `protocol violation: job ci cannot send "teleport"`)
	require.Equal(t, bundle.TypeViolation, (<-violation).Type)
}

func TestACallWhoseBundleDoesNotAttachIsLost(t *testing.T) {
	// Arrange
	l := startEngine(t, registry.Config{AttachTimeout: 50 * time.Millisecond})
	p := l.proxy(t)
	p.Set(faultproxy.Rule{Match: func(r *http.Request) bool { return r.URL.Path == bundle.EndpointCall.Path() }, Fault: faultproxy.Answer(http.StatusServiceUnavailable, "attach refused")})
	r := peerVia(t, l, p.URL(), func(context.Context, bundle.Work, *bundleStream) {})
	effects := Effects{Record: func(context.Context, Effect) error { return nil }}

	// Act
	_, logged, err := r.RunCall(t.Context(), State{}, nil, CallIn{Tool: message.ToolCall{ID: "c1", Name: "lookup", Arguments: "{}"}}, effects, func(session.Event) {})

	// Assert
	require.ErrorIs(t, err, registry.ErrLost)
	require.Empty(t, logged(false))
}
