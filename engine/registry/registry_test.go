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
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
)

func TestCheckRefusesWhatTheEngineCannotRun(t *testing.T) {
	schema := map[string]any{"type": "object"}
	valid := agenthost.Manifest{
		AgentHost: agenthost.Info{Name: "acme-agents"},
		Models:    []agenthost.Model{{Name: "main", Provider: "claude", Model: "claude-opus-5-5"}},
		Tools:     []agenthost.Tool{{Name: "web_search", Schema: schema, Builtin: "web"}, {Name: "save", Schema: schema, Builtin: "knowledge"}},
		Knowledge: &agenthost.Knowledge{
			Store: agenthost.Backend{Kind: "postgres"}, Namespace: brain.Namespace{{Name: "tenant", Value: "acme"}},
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
	unknown := valid
	unknown.Tools = []agenthost.Tool{{Name: "x", Schema: schema, Builtin: "gadgets"}}
	cases := []struct {
		name string
		req  agenthost.Register
		err  string
	}{
		{"another protocol and a manifest that does not decode", agenthost.Register{Protocol: 2, Manifest: json.RawMessage(`{"extra":1}`)},
			"protocol 2 is not the engine's 1\nmanifest: frame: body: json: unknown field \"extra\""},
		{"a built-in whose requirement is missing", register(agenthost.Protocol, valid),
			"tools[1]: built-in save needs write_kinds"},
		{"store and graph kinds the engine cannot open", register(agenthost.Protocol, unsupported),
			"knowledge.graph and secrets.brain.graph are not both set\nknowledge.store.kind \"sqlite\" is none of [memory postgres]\nknowledge.graph.kind \"neo4j\" is none of [helixgraph memory]\ntools[1]: built-in save needs write_kinds"},
		{"a built-in group that is not known", register(agenthost.Protocol, unknown),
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

func TestCurrentWaitsForARegistrationUntilItsContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := New(Config{}).Current(ctx)

	require.ErrorIs(t, err, context.Canceled)
}
