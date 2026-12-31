package registry

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

func TestCheckRefusesWhatTheEngineCannotRun(t *testing.T) {
	schema := map[string]any{"type": "object"}
	valid := agenthost.Manifest{
		AgentHost: agenthost.Info{Name: "acme-agents"},
		Models:    []agenthost.Model{{Name: "main", Provider: "claude", Model: "claude-opus-5-5"}},
		Tools:     []agenthost.Tool{{Name: "lookup", Schema: schema}},
		Knowledge: &agenthost.Knowledge{
			Store: agenthost.Backend{Kind: "postgres"}, Namespace: knowledge.Namespace{{Name: "tenant", Value: "acme"}},
		},
		Agents: []agenthost.Agent{{Name: "support", Model: "main"}},
	}
	secrets := agenthost.Secrets{
		Providers: map[string]agenthost.Provider{"claude": {Kind: "anthropic"}},
		Brain:     &agenthost.BrainSecrets{Store: agenthost.DSN{DSN: "postgres://db"}},
	}
	register := func(protocol int, m agenthost.Manifest) agenthost.Register {
		raw, err := json.Marshal(m)
		require.NoError(t, err)
		return agenthost.Register{Protocol: protocol, Manifest: raw, Secrets: secrets}
	}
	unnamed := valid
	unnamed.AgentHost.Name = ""
	stranger := &x509.Certificate{DNSNames: []string{"intruder.acme.test"}, URIs: []*url.URL{{Scheme: "spiffe", Host: "acme.test", Path: "/intruder"}}}
	cases := []struct {
		name string
		cert *x509.Certificate
		req  agenthost.Register
		err  string
	}{
		{"another protocol and a manifest that does not decode", registrytest.Certificate, agenthost.Register{Protocol: 2, Manifest: json.RawMessage(`{"extra":1}`)},
			"protocol 2 is not the engine's 1\nmanifest: frame: body: json: unknown field \"extra\""},
		{"another protocol and a manifest its secrets do not fit", registrytest.Certificate, register(2, unnamed),
			"protocol 2 is not the engine's 1\nthe agent host has no name: give it one"},
		{"a client certificate that is no agent host's", stranger, register(agenthost.Protocol, valid),
			"the client certificate's SANs [\"intruder.acme.test\" \"spiffe://acme.test/intruder\"] name no agent host: add one to the engine's agent hosts"},
	}
	s := New(Config{AgentHosts: []string{registrytest.ID}})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := s.check(c.cert, c.req)

			require.EqualError(t, err, c.err)
		})
	}
}

func TestAStreamThatDoesNotStartWithItsFrameIsAViolation(t *testing.T) {
	srv := httptest.NewServer(New(Config{}))
	t.Cleanup(srv.Close)
	cases := map[string]string{
		agenthost.PathRegister:        "the control stream must start with register",
		agenthost.EndpointHost.Path(): "the stream must start with attach",
	}
	for path, text := range cases {
		t.Run(path, func(t *testing.T) {
			var body bytes.Buffer
			require.NoError(t, agenthost.Write(agenthost.NewWriter(&body), agenthost.New("hello", nil, struct{}{})))

			res, err := http.Post(srv.URL+path, "application/octet-stream", &body)
			require.NoError(t, err)
			defer res.Body.Close()
			answer, err := agenthost.Read(agenthost.NewReader(res.Body))
			require.NoError(t, err)
			var v agenthost.Violation
			require.NoError(t, answer.Decode(&v))

			require.Equal(t, agenthost.TypeViolation, answer.Type)
			require.Equal(t, text, v.Text)
		})
	}
}

func TestTheEngineAnswersRegisterByItsRequestID(t *testing.T) {
	manifest, err := json.Marshal(agenthost.Manifest{
		AgentHost: agenthost.Info{Name: "acme-agents"},
		Models:    []agenthost.Model{{Name: "main", Provider: "claude", Model: "claude-opus-5-5"}},
		Agents:    []agenthost.Agent{{Name: "support", Model: "main"}},
	})
	require.NoError(t, err)
	secrets := agenthost.Secrets{Providers: map[string]agenthost.Provider{"claude": {Kind: "anthropic"}}}
	cases := map[string]struct {
		protocol int
		answer   string
	}{
		"installed": {agenthost.Protocol, agenthost.TypeResult},
		"refused":   {agenthost.Protocol + 1, agenthost.TypeError},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			var body bytes.Buffer
			req := agenthost.New(agenthost.TypeRegister, nil, agenthost.Register{Protocol: c.protocol, Manifest: manifest, Secrets: secrets})
			req.ID = 3
			require.NoError(t, agenthost.Write(agenthost.NewWriter(&body), req))
			rec := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, agenthost.PathRegister, &body)
			r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{registrytest.Certificate}}

			New(Config{AgentHosts: []string{registrytest.ID}}).ServeHTTP(rec, r)
			answer, err := agenthost.Read(agenthost.NewReader(rec.Body))

			require.NoError(t, err)
			require.Equal(t, c.answer, answer.Type)
			require.Equal(t, uint64(3), answer.Re)
		})
	}
}

func TestCurrentWaitsForARegistrationUntilItsContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := New(Config{}).Current(ctx)

	require.ErrorIs(t, err, context.Canceled)
}

// waiting is a context that closes asked once Current waits on it.
type waiting struct {
	context.Context
	asked chan struct{}
	once  sync.Once
}

func (w *waiting) Done() <-chan struct{} {
	w.once.Do(func() { close(w.asked) })
	return w.Context.Done()
}

func TestCurrentWaitsForARegistrationToBeInstalled(t *testing.T) {
	s := New(Config{})
	ctx := &waiting{Context: t.Context(), asked: make(chan struct{})}
	got := make(chan *Registration, 1)
	go func() {
		reg, _ := s.Current(ctx)
		got <- reg
	}()
	<-ctx.asked

	reg := registered(t, s, "host")

	require.Same(t, reg, <-got)
}

// registered is s with a registration of the agent host whose client
// certificate is peer installed as the active one, until the test ends.
func registered(t *testing.T, s *Server, peer string) *Registration {
	t.Helper()
	ctx, cancel := context.WithCancelCause(context.Background())
	t.Cleanup(func() { cancel(nil) })
	reg := &Registration{server: s, peer: []byte(peer), outbox: make(chan agenthost.Envelope, 1), done: make(chan struct{}), ctx: ctx, cancel: cancel}
	s.install(reg)
	return reg
}

// opening opens a call stream of reg in the background, and is the
// ticket of its work notification and where Open's outcome arrives.
func opening(t *testing.T, reg *Registration) (string, <-chan error, <-chan *Stream) {
	t.Helper()
	errs, streams := make(chan error, 1), make(chan *Stream, 1)
	go func() {
		s, err := reg.Open(t.Context(), agenthost.EndpointCall)
		errs <- err
		streams <- s
	}()
	var work agenthost.Work
	if err := (<-reg.outbox).Decode(&work); err != nil {
		t.Fatal(err)
	}
	return work.Ticket, errs, streams
}

// attach attaches to s's call endpoint with ticket as the agent host
// whose client certificate is peer, and is the engine's answer, closed
// once the engine ends the stream.
func attach(t *testing.T, s *Server, ticket, peer string) <-chan agenthost.Envelope {
	t.Helper()
	body, w := io.Pipe()
	t.Cleanup(func() { _ = w.Close() })
	go func() {
		_ = agenthost.Write(agenthost.NewWriter(w), agenthost.New(agenthost.TypeAttach, nil, agenthost.Attach{Ticket: ticket}))
	}()
	r := httptest.NewRequestWithContext(context.Background(), http.MethodPost, agenthost.EndpointCall.Path(), body)
	r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{{Raw: []byte(peer)}}}
	answers := make(chan agenthost.Envelope, 1)
	go func() {
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, r)
		if e, err := agenthost.Read(agenthost.NewReader(rec.Body)); err == nil {
			answers <- e
		}
		close(answers)
	}()
	return answers
}

func TestATicketAttachesOnce(t *testing.T) {
	s := New(Config{})
	reg := registered(t, s, "host")
	ticket, opened, streams := opening(t, reg)
	attached := attach(t, s, ticket, "host")
	require.NoError(t, <-opened)

	again := <-attach(t, s, ticket, "host")
	(<-streams).Close()
	_, open := <-attached

	require.Equal(t, agenthost.TypeViolation, again.Type)
	require.False(t, open)
}

func TestATicketAttachesOnlyFromItsOwnAgentHost(t *testing.T) {
	s := New(Config{})
	reg := registered(t, s, "host")
	ticket, opened, streams := opening(t, reg)

	foreign := <-attach(t, s, ticket, "intruder")
	attached := attach(t, s, ticket, "host")
	openErr := <-opened
	(<-streams).Close()
	_, open := <-attached

	require.Equal(t, agenthost.TypeViolation, foreign.Type)
	require.NoError(t, openErr)
	require.False(t, open)
}

func TestOpenEndsWithItsContextBeforeTheAgentHostTakesTheWork(t *testing.T) {
	s := New(Config{})
	reg := &Registration{server: s, outbox: make(chan agenthost.Envelope), done: make(chan struct{}), ctx: t.Context()}
	s.install(reg)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := reg.Open(ctx, agenthost.EndpointCall)

	require.ErrorIs(t, err, context.Canceled)
}

func TestATicketDoesNotAttachAfterTheAttachTimeout(t *testing.T) {
	s := New(Config{})
	reg := registered(t, s, "host")
	ctx, timeOut := context.WithCancelCause(t.Context())
	opened := make(chan error, 1)
	go func() {
		_, err := reg.Open(ctx, agenthost.EndpointCall)
		opened <- err
	}()
	var work agenthost.Work
	require.NoError(t, (<-reg.outbox).Decode(&work))

	timeOut(errNoAttach)
	openErr := <-opened
	expired := <-attach(t, s, work.Ticket, "host")

	require.ErrorIs(t, openErr, ErrLost)
	require.ErrorContains(t, openErr, "did not attach in time")
	require.Equal(t, agenthost.TypeViolation, expired.Type)
}

func TestAStreamWhoseFramesBreakTheLinkIsAnsweredWithAViolationAndClosed(t *testing.T) {
	header := func(size int) []byte {
		h := binary.BigEndian.AppendUint32(nil, uint32(size)) //nolint:gosec // test sizes
		h = append(h, frame.Control)
		return append(h, 0, 0, 0, 1, 0, 0, 0, 0)
	}
	cases := map[string][]byte{
		"a frame larger than the link takes": header(frame.Size + 1),
		"a message that is no envelope":      append(header(8), "teleport"...),
	}
	for name, broken := range cases {
		t.Run(name, func(t *testing.T) {
			s := New(Config{AgentHosts: []string{registrytest.ID}})
			answers := make(chan agenthost.Envelope, 1)
			ended := make(chan error, 1)
			_, err := registrytest.Register(t, s, registrytest.Manifest(), registrytest.Secrets(""), func(st *registrytest.Stream) {
				_, _ = st.Write(broken)
				answer, _ := st.Recv()
				answers <- answer
				_, err := st.Recv()
				ended <- err
			})
			require.NoError(t, err)
			stream, err := s.Active().Open(t.Context(), agenthost.EndpointCall)
			require.NoError(t, err)

			_, recvErr := stream.Recv()

			require.ErrorIs(t, recvErr, fault.ErrFailed)
			require.ErrorIs(t, recvErr, frame.ErrViolation)
			require.Equal(t, agenthost.TypeViolation, (<-answers).Type)
			require.ErrorIs(t, <-ended, io.EOF)
		})
	}
}

// echo serves an agent host's stream by sending back each frame it gets.
func echo(s *registrytest.Stream) {
	for {
		e, err := s.Recv()
		if err != nil || s.Send(e) != nil {
			return
		}
	}
}

// echoed sends e on s and is what the agent host sent back.
func echoed(t *testing.T, s *Stream, e agenthost.Envelope) agenthost.Envelope {
	t.Helper()
	require.NoError(t, s.Send(e))
	got, err := s.Recv()
	require.NoError(t, err)
	return got
}

func TestALaterRegistrationReplacesTheActiveOneWhichDrains(t *testing.T) {
	s := New(Config{AgentHosts: []string{registrytest.ID}})
	first, second := registrytest.Manifest("lookup"), registrytest.Manifest()
	secrets := registrytest.Secrets("")
	raw, err := json.Marshal(first)
	require.NoError(t, err)
	_, err = registrytest.Register(t, s, first, secrets, echo)
	require.NoError(t, err)
	old := s.Active()
	draining, err := old.Open(t.Context(), agenthost.EndpointCall)
	require.NoError(t, err)
	hello := agenthost.New("hello", map[string]string{}, struct{}{})

	_, err = registrytest.Register(t, s, second, secrets, echo)
	require.NoError(t, err)
	<-old.Done()
	latest := s.Active()
	_, retiredErr := old.Open(t.Context(), agenthost.EndpointCall)
	fresh, openErr := latest.Open(t.Context(), agenthost.EndpointCall)
	drained := echoed(t, draining, hello)
	draining.Close()

	require.Equal(t, agenthost.Digest(raw), old.Digest)
	require.Equal(t, first, old.Manifest)
	require.Equal(t, secrets, old.Secrets)
	require.Equal(t, second, latest.Manifest)
	require.ErrorIs(t, retiredErr, ErrRetired)
	require.NoError(t, openErr)
	require.Equal(t, hello, echoed(t, fresh, hello))
	require.Equal(t, hello, drained)
}

func TestAHungUpRegistrationIsRemovedAndItsStreamsReset(t *testing.T) {
	s := New(Config{AgentHosts: []string{registrytest.ID}})
	host, err := registrytest.Register(t, s, registrytest.Manifest(), registrytest.Secrets(""), echo)
	require.NoError(t, err)
	old := s.Active()
	lost, err := old.Open(t.Context(), agenthost.EndpointCall)
	require.NoError(t, err)

	host.HangUp()
	<-old.Done()
	_, lostErr := lost.Recv()
	sendErr := lost.Send(agenthost.New("hello", nil, struct{}{}))
	active := s.Active()

	require.ErrorIs(t, lostErr, ErrLost)
	require.Error(t, sendErr)
	require.Nil(t, active)
}
