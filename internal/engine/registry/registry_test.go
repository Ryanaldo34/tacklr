package registry

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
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
	unsupported := valid
	unsupported.Knowledge = &agenthost.Knowledge{Store: agenthost.Backend{Kind: "sqlite"}, Graph: &agenthost.Backend{Kind: "neo4j"}, Namespace: valid.Knowledge.Namespace}
	cases := []struct {
		name string
		req  agenthost.Register
		err  string
	}{
		{"another protocol and a manifest that does not decode", agenthost.Register{Protocol: 2, Manifest: json.RawMessage(`{"extra":1}`)},
			"protocol 2 is not the engine's 1\nmanifest: frame: body: json: unknown field \"extra\""},
		{"store and graph kinds the engine cannot open", register(agenthost.Protocol, unsupported),
			"knowledge.graph and secrets.brain.graph are not both set\nknowledge.store.kind \"sqlite\" is none of [memory postgres]\nknowledge.graph.kind \"neo4j\" is none of [helixgraph memory]"},
	}
	s := New(Config{})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := s.check(c.req)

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
			require.NoError(t, agenthost.Write(&body, agenthost.New("hello", nil, struct{}{})))

			res, err := http.Post(srv.URL+path, "application/octet-stream", &body)
			require.NoError(t, err)
			defer res.Body.Close()
			answer, err := agenthost.Read(res.Body)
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
			require.NoError(t, agenthost.Write(&body, req))
			rec := httptest.NewRecorder()

			New(Config{}).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, agenthost.PathRegister, &body))
			answer, err := agenthost.Read(rec.Body)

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
		_ = agenthost.Write(w, agenthost.New(agenthost.TypeAttach, nil, agenthost.Attach{Ticket: ticket}))
	}()
	r := httptest.NewRequestWithContext(context.Background(), http.MethodPost, agenthost.EndpointCall.Path(), body)
	r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{{Raw: []byte(peer)}}}
	answers := make(chan agenthost.Envelope, 1)
	go func() {
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, r)
		if e, err := agenthost.Read(rec.Body); err == nil {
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

func TestATicketDoesNotAttachAfterTheAttachTimeout(t *testing.T) {
	s := New(Config{AttachTimeout: time.Millisecond})
	reg := registered(t, s, "host")
	ticket, opened, _ := opening(t, reg)

	openErr := <-opened
	expired := <-attach(t, s, ticket, "host")

	require.ErrorIs(t, openErr, ErrLost)
	require.ErrorContains(t, openErr, "did not attach in time")
	require.Equal(t, agenthost.TypeViolation, expired.Type)
}
