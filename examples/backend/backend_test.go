package backend_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/examples/backend"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/session"
)

const token = "t0ken"

// api serves the backend over an engine on a memory ledger, whose agent
// deploys, which asks the user first, and answers with the result.
func api(t *testing.T) *httptest.Server {
	t.Helper()
	deploy := tacklr.NewTool(tacklr.ToolConfig{
		Name: "deploy", OnCall: []tacklr.OnCallFunc{tacklr.ToolPermissionOnCall},
		Handler: func(context.Context) (string, error) { return "deployed", nil },
	})
	agent := tacklr.AgentOptions{Model: testkit.ScriptedModel(t, testkit.CallThenAnswer("deploy", `{}`)), MaxWindowSize: 8192, Tools: []*tacklr.Tool{deploy}}
	e, err := engine.New(engine.Config{Agent: agent, Ledger: memory.New(), Secrets: session.NewMemorySecretStorage(), Addr: "backend-test"})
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

// follow reads the session's events from the backend until the test ends.
func follow(t *testing.T, server *httptest.Server, id string) <-chan session.Event {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/sessions/"+id+"/events", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	events := make(chan session.Event)
	go func() {
		defer resp.Body.Close()
		lines := bufio.NewScanner(resp.Body)
		for lines.Scan() {
			var ev session.Event
			if data, ok := strings.CutPrefix(lines.Text(), "data: "); ok && json.Unmarshal([]byte(data), &ev) == nil {
				select {
				case events <- ev:
				case <-t.Context().Done():
					return
				}
			}
		}
	}()
	return events
}

// until is the events up to the first of type want, which is the last.
func until(events <-chan session.Event, want session.EventType) []session.Event {
	var seen []session.Event
	for ev := range events {
		if seen = append(seen, ev); ev.Type == want {
			break
		}
	}
	return seen
}

func TestTheBackendRunsATurnThroughItsApprovalAndCancelsTheNext(t *testing.T) {
	server := api(t)
	status, body := call(t, server, http.MethodPost, "/sessions", "")
	require.Equal(t, http.StatusCreated, status, body)
	var created struct{ ID string }
	require.NoError(t, json.Unmarshal([]byte(body), &created))
	events := follow(t, server, created.ID)

	prompted, _ := call(t, server, http.MethodPost, "/sessions/"+created.ID+"/prompt", `{"text":"ship it"}`)
	asked := until(events, session.EventInterrupt)
	resumed, _ := call(t, server, http.MethodPost, "/sessions/"+created.ID+"/resume", `{"responses":{"`+asked[len(asked)-1].MessageID+`":{"optionId":"allow-once"}}}`)
	answered := until(events, session.EventComplete)
	call(t, server, http.MethodPost, "/sessions/"+created.ID+"/prompt", `{"text":"ship again"}`)
	until(events, session.EventInterrupt)
	cancelled, _ := call(t, server, http.MethodPost, "/sessions/"+created.ID+"/cancel", "")
	failed := until(events, session.EventError)

	require.Equal(t, http.StatusAccepted, prompted)
	require.Equal(t, http.StatusAccepted, resumed)
	require.True(t, slices.ContainsFunc(answered, func(ev session.Event) bool {
		return ev.Type == session.EventMessage && !ev.Delta && ev.Content == "done: deployed"
	}), "the turn's events %+v, want the answer", answered)
	require.Equal(t, http.StatusAccepted, cancelled)
	require.Equal(t, session.FailCancelled, failed[len(failed)-1].FailKind)
}
