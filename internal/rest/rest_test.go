package rest_test

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/rest"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// client is a client of base whose token store has creds, named api.
func client(base string, store *testcreds.Store) rest.Client {
	return rest.Client{
		Base:     base,
		HTTP:     http.DefaultClient,
		Token:    &mount.TokenHolder{Credentials: store, Session: "s", Name: "api"},
		MapError: func(e *rest.Error) error { return e },
	}
}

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
	token := mount.Credential{Name: "api", Token: "t"}
	cases := map[string]struct {
		client rest.Client
		method string
		path   string
	}{
		"a method that is not valid":  {client("http://127.0.0.1/", testcreds.New(token)), "NOT VALID", "files"},
		"an API that is gone":         {client(gone.URL+"/", testcreds.New(token)), http.MethodGet, "files"},
		"a link to another host":      {client("http://127.0.0.1/", testcreds.New(token)), http.MethodGet, "https://elsewhere.example/files"},
		"a token that cannot be read": {client("http://127.0.0.1/", testcreds.New()), http.MethodGet, "files"},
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
// that fails ends the call with its error, and a request refused again
// fails with the API's 401 reply.
func TestARefusedTokenRefreshesAndTheRequestGoesOnceMore(t *testing.T) {
	t.Parallel()
	type result struct {
		Sent string `json:"sent"`
	}
	refused := &rest.Error{Code: http.StatusUnauthorized, Message: "token refused", Body: []byte(`{"error": {"message": "token refused"}}`)}
	cases := map[string]struct {
		renews []string
		want   error
	}{
		"a refreshed token goes again":       {renews: []string{"fresh"}},
		"a failed refresh ends the call":     {want: &mount.Expired{Credentials: []string{"api"}}},
		"a token refused again is the reply": {renews: []string{"also-refused"}, want: refused},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := testcreds.New(mount.Credential{Name: "api", Token: "stale"})
			for _, token := range c.renews {
				store.Renews(mount.Credential{Name: "api", Token: token})
			}
			var out result

			err := client(freshOnly(t).URL+"/", store).Call(t.Context(), http.MethodPost, "files", nil, result{Sent: "x"}, &out)

			require.Equal(t, c.want, err)
			if c.want == nil {
				require.Equal(t, "x", out.Sent)
			}
			require.Equal(t, []testcreds.Call{{Op: "get", Session: "s", Name: "api"}, {Op: "refresh", Session: "s", Name: "api"}}, store.Calls())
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
	var got *rest.Error
	api := rest.Client{Base: srv.URL + "/", HTTP: srv.Client(), MapError: func(e *rest.Error) error { got = e; return errors.ErrUnsupported }}

	err := api.Call(t.Context(), http.MethodGet, "files", nil, nil, nil)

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
	api := rest.Client{Base: srv.URL + "/", HTTP: srv.Client(), Header: http.Header{"X-Api-Key": {"key"}}, MapError: func(e *rest.Error) error { return e }}

	err := api.Call(t.Context(), http.MethodPost, "search", nil, map[string]string{}, nil)

	require.Equal(t, &rest.Error{Code: http.StatusUnauthorized, Body: []byte("key ")}, err)
}

// TestMediaOpensTheReplyOfALinkUnderBase: a link under Base goes with its
// query and the Media header, and a call with no out drops the reply.
func TestMediaOpensTheReplyOfALinkUnderBase(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.URL.RequestURI()+" "+r.Header.Get("Range"))
	}))
	t.Cleanup(srv.Close)
	api := rest.Client{Base: srv.URL + "/", HTTP: srv.Client(), MapError: func(e *rest.Error) error { return e }}

	res, mediaErr := api.Media(t.Context(), srv.URL+"/files/a", url.Values{"alt": {"media"}}, http.Header{"Range": {"bytes=0-1"}})
	dropErr := api.Call(t.Context(), http.MethodGet, "files", nil, nil, nil)

	require.NoError(t, mediaErr)
	body, err := io.ReadAll(res.Body)
	require.NoError(t, errors.Join(err, res.Body.Close()))
	require.Equal(t, "/files/a?alt=media bytes=0-1", string(body))
	require.NoError(t, dropErr)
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
