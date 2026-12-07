package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/internal/wire/bundle"
)

func TestCheckRefusesWhatTheEngineCannotRun(t *testing.T) {
	schema := map[string]any{"type": "object"}
	valid := bundle.Manifest{
		Bundle: bundle.Info{Name: "acme-agents"},
		Models: []bundle.Model{{Name: "main", Provider: "claude", Model: "claude-opus-5-5"}},
		Tools:  []bundle.Tool{{Name: "web_search", Schema: schema, Builtin: "web"}, {Name: "save", Schema: schema, Builtin: "knowledge"}},
		Knowledge: &bundle.Knowledge{
			Store: bundle.Backend{Kind: "postgres"}, Namespace: brain.Namespace{{Name: "tenant", Value: "acme"}},
		},
		Agents: []bundle.Agent{{Name: "support", Model: "main"}},
	}
	secrets := bundle.Secrets{
		Providers: map[string]bundle.Provider{"claude": {Kind: "anthropic"}},
		Brain:     &bundle.BrainSecrets{Store: bundle.DSN{DSN: "postgres://db"}},
	}
	register := func(protocol int, m bundle.Manifest) bundle.Register {
		raw, err := json.Marshal(m)
		require.NoError(t, err)
		return bundle.Register{Protocol: protocol, Manifest: raw, Secrets: secrets}
	}
	unsupported := valid
	unsupported.Knowledge = &bundle.Knowledge{Store: bundle.Backend{Kind: "sqlite"}, Graph: &bundle.Backend{Kind: "neo4j"}, Namespace: valid.Knowledge.Namespace}
	unknown := valid
	unknown.Tools = []bundle.Tool{{Name: "x", Schema: schema, Builtin: "gadgets"}}
	cases := []struct {
		name string
		req  bundle.Register
		err  string
	}{
		{"another protocol and a manifest that does not decode", bundle.Register{Protocol: 2, Manifest: json.RawMessage(`{"extra":1}`)},
			"protocol 2 is not the engine's 1\nmanifest: frame: body: json: unknown field \"extra\""},
		{"a built-in whose requirement is missing", register(bundle.Protocol, valid),
			"tools[1]: built-in save needs write_kinds"},
		{"store and graph kinds the engine cannot open", register(bundle.Protocol, unsupported),
			"knowledge.graph and secrets.brain.graph are not both set\nknowledge.store.kind \"sqlite\" is none of [postgres]\nknowledge.graph.kind \"neo4j\" is none of [helixgraph]\ntools[1]: built-in save needs write_kinds"},
		{"a built-in group that is not known", register(bundle.Protocol, unknown),
			"tools[0]: built-in group \"gadgets\" is not known"},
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
		bundle.PathRegister:        "the control stream must start with register",
		bundle.EndpointHost.Path(): "the stream must start with attach",
	}
	for path, text := range cases {
		t.Run(path, func(t *testing.T) {
			var body bytes.Buffer
			require.NoError(t, bundle.Write(&body, bundle.New("hello", nil, struct{}{})))

			res, err := http.Post(srv.URL+path, "application/octet-stream", &body)
			require.NoError(t, err)
			defer res.Body.Close()
			answer, err := bundle.Read(res.Body)
			require.NoError(t, err)
			var v bundle.Violation
			require.NoError(t, answer.Decode(&v))

			require.Equal(t, bundle.TypeViolation, answer.Type)
			require.Equal(t, text, v.Text)
		})
	}
}

func TestCurrentWaitsForARegistrationUntilItsContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := New(Config{}).Current(ctx)

	require.ErrorIs(t, err, context.Canceled)
}
