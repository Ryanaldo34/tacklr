package backend_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/examples/backend"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/session"
)

const token = "t0ken"

// api serves the backend over an engine on a memory ledger.
func api(t *testing.T) *httptest.Server {
	t.Helper()
	e, err := engine.New(engine.Config{Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "backend-test"})
	require.NoError(t, err)
	server := httptest.NewServer(backend.New(e, token))
	t.Cleanup(func() {
		server.Close()
		require.NoError(t, e.Shutdown(context.Background()))
	})
	return server
}

// call sends a request with the token and returns its status and body.
func call(t *testing.T, server *httptest.Server, method, path, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, server.URL+path, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(out)
}

func TestTheBackendRefusesWhatItCannotServe(t *testing.T) {
	server := api(t)
	cases := []struct {
		name, method, path, body string
		status                   int
	}{
		{"a body that is not JSON", http.MethodPost, "/sessions/missing/prompt", "{", http.StatusBadRequest},
		{"a resume that is not JSON", http.MethodPost, "/sessions/missing/resume", "[", http.StatusBadRequest},
		{"an after that is not a number", http.MethodGet, "/sessions/missing/events?after=x", "", http.StatusBadRequest},
		{"a session that is not there", http.MethodPost, "/sessions/missing/prompt", `{"text":"hi"}`, http.StatusNotFound},
		{"the events of a session that is not there", http.MethodGet, "/sessions/missing/events", "", http.StatusNotFound},
		{"the events after a seq of a session that is not there", http.MethodGet, "/sessions/missing/events?after=0", "", http.StatusNotFound},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			status, body := call(t, server, c.method, c.path, c.body)

			require.Equal(t, c.status, status, body)
		})
	}
}

func TestTheBackendRefusesARequestWithoutTheToken(t *testing.T) {
	server := api(t)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/sessions", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer wrong")

	resp, err := server.Client().Do(req)

	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
}
