package tacklr_test

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/ryanaldo34/tacklr"
	wire "github.com/ryanaldo34/tacklr/internal/wire/hostapi"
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

// TestSocket_aCommandIsAnsweredWhileItsEventsWaitUnread: a command whose
// answer follows more events than anyone has read is answered; the
// events wait in Events, every logged one and socketDeltas deltas.
func TestSocket_aCommandIsAnsweredWhileItsEventsWaitUnread(t *testing.T) {
	t.Parallel()
	// Arrange
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		var cmd wire.Command
		if wsjson.Read(r.Context(), conn, &cmd) != nil {
			return
		}
		for i := range 300 {
			_ = wsjson.Write(r.Context(), conn, wire.Message{Type: wire.MessageEvent, Event: &session.Event{Type: session.EventMessage, Delta: true, Content: fmt.Sprint(i)}})
		}
		for _, seq := range []session.Seq{7, 8} {
			_ = wsjson.Write(r.Context(), conn, wire.Message{Type: wire.MessageEvent, Event: &session.Event{Type: session.EventMessage, Seq: seq}})
		}
		_ = wsjson.Write(r.Context(), conn, wire.Message{Type: wire.MessageDone, ID: cmd.ID})
		_ = conn.Close(websocket.StatusNormalClosure, "")
	}))
	t.Cleanup(srv.Close)
	s, err := tacklr.NewClient(srv.URL, srv.Client().Transport.(*http.Transport).TLSClientConfig).Subscribe(t.Context(), "s1", 0)
	if err != nil {
		t.Fatal(err)
	}

	// Act
	promptErr := s.Prompt(t.Context(), session.Prompt{Text: "hi"})
	var deltas int
	var logged []session.Seq
	for ev := range s.Events() {
		if ev.Delta {
			deltas++
		} else {
			logged = append(logged, ev.Seq)
		}
	}

	// Assert
	if promptErr != nil || deltas != 256 || !slices.Equal(logged, []session.Seq{7, 8}) || s.Err() != nil {
		t.Fatalf("prompt %v; Events had %d deltas and logged %v, socket %v; want it answered, then 256 deltas and 7, 8", promptErr, deltas, logged, s.Err())
	}
}
