package tacklr_test

import (
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/session"
)

// TestClient_aClientOfNoEngineFailsWithItsConnectionsError: a request or
// a socket the client cannot send or connect, and an answer that is not
// the host API's, fail with what went wrong, never a rejection.
func TestClient_aClientOfNoEngineFailsWithItsConnectionsError(t *testing.T) {
	t.Parallel()
	// Arrange
	config := &tls.Config{MinVersion: tls.VersionTLS13}
	proxy := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "upstream down", http.StatusBadGateway)
	}))
	t.Cleanup(proxy.Close)

	// Act
	_, refused := tacklr.NewClient("https://127.0.0.1:1", config).Status(t.Context(), "s1")
	_, unreachable := tacklr.NewClient("https://127.0.0.1:1", config).Subscribe(t.Context(), "s1", 0)
	_, malformed := tacklr.NewClient("https://bad host", config).Status(t.Context(), "s1")
	_, foreign := tacklr.NewClient(proxy.URL, proxy.Client().Transport.(*http.Transport).TLSClientConfig).Status(t.Context(), "s1")

	// Assert
	for _, err := range []error{refused, unreachable, malformed, foreign} {
		if _, ok := errors.AsType[*session.Rejection](err); err == nil || ok {
			t.Fatalf("a client of no engine %v; want what went wrong", err)
		}
	}
}
