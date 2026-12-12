package hostapi

import (
	"cmp"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	wire "github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/session"
)

// TestRejection_isTheEnginesErrorByItsKind: a command's error is a
// rejection by its kind: a rejection as it is, a session another engine
// process owns unavailable with its owner, a prompt past the next a
// conflict with how many prompts the session took, what is not there not
// found, what is wrong invalid, and anything else unavailable.
func TestRejection_isTheEnginesErrorByItsKind(t *testing.T) {
	t.Parallel()
	denied := &session.Rejection{Kind: session.RejectUnauthorized, Text: "no"}
	cases := map[string]struct {
		err  error
		want session.Rejection
	}{
		"a rejection":            {denied, *denied},
		"another owner's":        {&engine.OwnerError{ID: "s1", Owner: "other"}, session.Rejection{Kind: session.RejectUnavailable, Owner: "other"}},
		"a prompt past the next": {&engine.PromptError{ID: "s1", Number: 5, Took: 3}, session.Rejection{Kind: session.RejectConflict, Prompts: 3}},
		"no session":             {ledger.ErrNotFound, session.Rejection{Kind: session.RejectNotFound}},
		"no agent":               {fmt.Errorf("agent: %w", fault.ErrNotFound), session.Rejection{Kind: session.RejectNotFound}},
		"no record":              {brain.ErrNotFound, session.Rejection{Kind: session.RejectNotFound}},
		"a bad request":          {fault.ErrInvalid, session.Rejection{Kind: session.RejectInvalid}},
		"a bad file":             {brain.ErrInvalid, session.Rejection{Kind: session.RejectInvalid}},
		"no agent host":          {engine.ErrUnavailable, session.Rejection{Kind: session.RejectUnavailable}},
	}
	for name, c := range cases {
		// Act
		got := rejection(c.err)

		// Assert
		if got.Kind != c.want.Kind || got.Owner != c.want.Owner || got.Prompts != c.want.Prompts || got.Text != cmp.Or(c.want.Text, c.err.Error()) {
			t.Errorf("%s: %+v; want %+v with the error's text", name, got, c.want)
		}
	}
}

// from is a request of the client whose certificate's common name is cn,
// with the gateway's caller headers.
func from(cn, method, target, body string) *http.Request {
	r := httptest.NewRequest(method, target, strings.NewReader(body))
	r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{CommonName: cn}}}}
	r.Header.Set("X-Caller", "alice")
	r.Header.Set("X-Claims", `{"tenant":"acme"}`)
	return r
}

// TestCaller_aGatewayNamesItsCallerAndAnyOtherClientIsItsCertificate: a
// request of the gateway's certificate is the caller its headers name,
// with their claims; another client's is its certificate's subject,
// whatever its headers say.
func TestCaller_aGatewayNamesItsCallerAndAnyOtherClientIsItsCertificate(t *testing.T) {
	t.Parallel()
	// Arrange
	s := New(Config{Gateways: []string{"CN=gateway"}, SubjectHeader: "X-Caller", ClaimsHeader: "X-Claims"})

	// Act
	gateway := s.caller(from("gateway", http.MethodGet, "/v1/sessions/s1", ""))
	app := s.caller(from("app", http.MethodGet, "/v1/sessions/s1", ""))

	// Assert
	if gateway.Subject != "alice" || gateway.Claims["tenant"] != "acme" || app.Subject != "CN=app" || app.Claims != nil {
		t.Fatalf("the gateway's caller %+v, the app's %+v; want alice of acme, then CN=app", gateway, app)
	}
}

// TestServe_aRequestTheEngineCannotTakeIsRejectedByItsKind: a request
// whose body or query does not read is invalid, a session that is not
// there is not found, and a create while no agent host is registered,
// which none can authorize, is unavailable; each answers with the HTTP
// status of its kind.
func TestServe_aRequestTheEngineCannotTakeIsRejectedByItsKind(t *testing.T) {
	t.Parallel()
	// Arrange
	e, err := engine.New(engine.Config{Ledger: memory.New(), Registry: registry.New(registry.Config{}), Addr: "proc"})
	if err != nil {
		t.Fatal(err)
	}
	s := New(Config{Engine: e})
	cases := map[string]struct {
		r      *http.Request
		status int
		kind   session.RejectionKind
	}{
		"a body that does not read":   {from("app", http.MethodPost, "/v1/sessions/s1/prompt", "{"), http.StatusBadRequest, session.RejectInvalid},
		"a query that does not read":  {from("app", http.MethodGet, "/v1/sessions/s1/events?after=x", ""), http.StatusBadRequest, session.RejectInvalid},
		"a session that is not there": {from("app", http.MethodGet, "/v1/sessions/nobody", ""), http.StatusNotFound, session.RejectNotFound},
		"no agent host":               {from("app", http.MethodPut, "/v1/sessions/s1", "{}"), http.StatusServiceUnavailable, session.RejectUnavailable},
	}
	for name, c := range cases {
		// Act
		w := httptest.NewRecorder()
		s.mux.ServeHTTP(w, c.r)

		// Assert
		var got session.Rejection
		if err := json.NewDecoder(w.Body).Decode(&got); err != nil || w.Code != c.status || got.Kind != c.kind {
			t.Errorf("%s: %d %+v %v; want %d %s", name, w.Code, got, err, c.status, c.kind)
		}
	}
}

// TestRun_aCommandTheEngineCannotRunIsRejectedByItsKind: a command of no
// action the host API has is invalid, and an ingest while no agent host
// is registered is unavailable.
func TestRun_aCommandTheEngineCannotRunIsRejectedByItsKind(t *testing.T) {
	t.Parallel()
	// Arrange
	e, err := engine.New(engine.Config{Ledger: memory.New(), Registry: registry.New(registry.Config{}), Addr: "proc"})
	if err != nil {
		t.Fatal(err)
	}
	s := New(Config{Engine: e})

	// Act
	_, unknown := s.run(t.Context(), wire.Command{Action: "summon", Session: "s1"})
	_, ingest := s.run(t.Context(), wire.Command{Action: wire.ActionIngest, File: knowledge.File{Path: "/a.md", Kind: "doc"}})

	// Assert
	if rejection(unknown).Kind != session.RejectInvalid || rejection(ingest).Kind != session.RejectUnavailable {
		t.Fatalf("an unknown command %v, an ingest %v; want it invalid, then unavailable", unknown, ingest)
	}
}
