package rest_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/rest"
)

// tokens is a token source: current, replaced by next on a refresh that
// does not fail, and the stale tokens it was asked to refresh. No current
// token is errNoToken.
type tokens struct {
	current, next string
	refreshErr    error
	refreshed     []string
}

func (s *tokens) client(base string) rest.Client {
	return rest.Client{
		Base: base,
		HTTP: http.DefaultClient,
		Token: func(context.Context) (string, error) {
			if s.current == "" {
				return "", errNoToken
			}
			return s.current, nil
		},
		Refresh: func(_ context.Context, stale string) error {
			s.refreshed = append(s.refreshed, stale)
			if s.refreshErr == nil {
				s.current = s.next
			}
			return s.refreshErr
		},
		MapError: func(e *rest.Error) error { return e },
	}
}

var errNoToken = errors.New("no token")

// freshOnly answers 401 to any token but fresh, and echoes the JSON body
// of a request with the fresh token.
func freshOnly(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fresh" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error": {"message": "token refused"}}`))
			return
		}
		_, _ = io.Copy(w, r.Body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestACallThatCannotBeSentFails: a bad method, an API that is gone, a
// link off Base (it would get the bearer token) and a token that cannot be
// read fail the call.
func TestACallThatCannotBeSentFails(t *testing.T) {
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	cases := map[string]struct {
		client rest.Client
		method string
		path   string
	}{
		"a method that is not valid":  {(&tokens{current: "t"}).client("http://127.0.0.1/"), "NOT VALID", "files"},
		"an API that is gone":         {(&tokens{current: "t"}).client(gone.URL + "/"), http.MethodGet, "files"},
		"a link to another host":      {(&tokens{current: "t"}).client("http://127.0.0.1/"), http.MethodGet, "https://elsewhere.example/files"},
		"a token that cannot be read": {(&tokens{}).client("http://127.0.0.1/"), http.MethodGet, "files"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			err := c.client.Call(t.Context(), c.method, c.path, nil, nil, nil)

			require.Error(t, err)
		})
	}
}

// TestARefusedTokenRefreshesAndTheRequestGoesOnceMore: a 401 refreshes the
// token it refused and sends the request again with its body. A refresh
// that fails, or leaves no token to send, ends the call with its error,
// and a request refused again fails with the API's 401 reply.
func TestARefusedTokenRefreshesAndTheRequestGoesOnceMore(t *testing.T) {
	t.Parallel()
	errRefresh := errors.New("refresh failed")
	type result struct {
		Sent string `json:"sent"`
	}
	refused := &rest.Error{Code: http.StatusUnauthorized, Message: "token refused", Body: []byte(`{"error": {"message": "token refused"}}`)}
	cases := map[string]struct {
		next       string
		refreshErr error
		want       error
		refreshed  []string
	}{
		"a refreshed token goes again":       {next: "fresh", refreshed: []string{"stale"}},
		"a failed refresh ends the call":     {refreshErr: errRefresh, want: errRefresh, refreshed: []string{"stale"}},
		"a refresh with no token ends it":    {want: errNoToken, refreshed: []string{"stale"}},
		"a token refused again is the reply": {next: "also-refused", want: refused, refreshed: []string{"stale"}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := freshOnly(t)
			src := &tokens{current: "stale", next: c.next, refreshErr: c.refreshErr}
			client := src.client(srv.URL + "/")
			var out result

			err := client.Call(t.Context(), http.MethodPost, "files", nil, result{Sent: "x"}, &out)

			require.Equal(t, c.want, err)
			if c.want == nil {
				require.Equal(t, "x", out.Sent)
			}
			require.Equal(t, c.refreshed, src.refreshed)
		})
	}
}

// TestAnErrorReplyIsTheMappedError: a non-2xx reply is what MapError makes
// of its status and message.
func TestAnErrorReplyIsTheMappedError(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": "slow down"}})
	}))
	t.Cleanup(srv.Close)
	client := (&tokens{current: "t"}).client(srv.URL + "/")
	var got *rest.Error
	client.MapError = func(e *rest.Error) error { got = e; return errors.ErrUnsupported }

	err := client.Call(t.Context(), http.MethodGet, "files", nil, nil, nil)

	require.ErrorIs(t, err, errors.ErrUnsupported)
	require.Equal(t, http.StatusTooManyRequests, got.Code)
	require.Equal(t, "slow down", got.Message)
	require.Equal(t, "HTTP 429: slow down", got.Error())
	require.Equal(t, "HTTP 429", (&rest.Error{Code: http.StatusTooManyRequests}).Error())
}

// TestAClientWithoutATokenSendsOnlyItsHeaderAndGetsTheRefusal: a client
// with no Token sends its Header and no bearer token, and a 401 is its
// reply, whose body MapError gets when it is not the error JSON.
func TestAClientWithoutATokenSendsOnlyItsHeaderAndGetsTheRefusal(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, r.Header.Get("X-Api-Key")+" "+r.Header.Get("Authorization"))
	}))
	t.Cleanup(srv.Close)
	client := rest.Client{Base: srv.URL + "/", HTTP: srv.Client(), Header: http.Header{"X-Api-Key": {"key"}}, MapError: func(e *rest.Error) error { return e }}

	err := client.Call(t.Context(), http.MethodPost, "search", nil, map[string]string{}, nil)

	require.Equal(t, &rest.Error{Code: http.StatusUnauthorized, Body: []byte("key ")}, err)
}

// TestRetryableIsATimeoutARateLimitOrAServerFailure: only those statuses
// may succeed when the same request goes again.
func TestRetryableIsATimeoutARateLimitOrAServerFailure(t *testing.T) {
	t.Parallel()
	got := map[int]bool{}
	for _, code := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusGatewayTimeout} {
		got[code] = rest.Retryable(code)
	}

	require.Equal(t, map[int]bool{400: false, 401: false, 408: true, 429: true, 500: true, 504: true}, got)
}
