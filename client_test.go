package tacklr_test

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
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

// TestClient_aRefusedRequestFailsWithTheEnginesRejection: the caller gets
// the refusal's kind and why, and the engine to send the session to.
func TestClient_aRefusedRequestFailsWithTheEnginesRejection(t *testing.T) {
	t.Parallel()
	// Arrange
	want := session.Rejection{Kind: session.RejectUnavailable, Text: "another engine owns it", Owner: "engine-2"}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(want)
	}))
	t.Cleanup(srv.Close)

	// Act
	err := tacklr.NewClient(srv.URL, srv.Client().Transport.(*http.Transport).TLSClientConfig).Prompt(t.Context(), "s1", session.Prompt{})

	// Assert
	got, ok := errors.AsType[*session.Rejection](err)
	if !ok || *got != want || err.Error() != "unavailable: another engine owns it" {
		t.Fatalf("a refused prompt = %v; want %v", err, &want)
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

// TestClient_eachRequestGoesToItsPathOfTheHostAPI: each request of the
// client is its method on its path for the session, its query and body
// as the host API reads them.
func TestClient_eachRequestGoesToItsPathOfTheHostAPI(t *testing.T) {
	t.Parallel()
	// Arrange
	var mu sync.Mutex
	var got []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		got = append(got, strings.TrimSpace(fmt.Sprintf("%s %s %s %s", r.Method, r.URL.Path, r.URL.RawQuery, body)))
		mu.Unlock()
		_, _ = w.Write([]byte("null"))
	}))
	t.Cleanup(srv.Close)
	c := tacklr.NewClient(srv.URL, srv.Client().Transport.(*http.Transport).TLSClientConfig)
	ctx := t.Context()

	// Act
	errs := []error{
		c.Prompt(ctx, "s1", session.Prompt{Text: "hi"}),
		c.Resume(ctx, "s1", session.Resume{}),
		c.Interrupt(ctx, "s1", session.Interrupt{StopJobs: true}),
		c.Close(ctx, "s1"),
		c.Delete(ctx, "s1"),
		c.Renewed(ctx, "s1", "drive"),
	}
	_, err := c.Create(ctx, session.Create{ID: "s1"})
	errs = append(errs, err)
	_, err = c.Jobs(ctx, "s1")
	errs = append(errs, err)
	_, err = c.Head(ctx, "s1")
	errs = append(errs, err)
	_, err = c.Events(ctx, "s1", 4, 10)
	errs = append(errs, err)
	_, err = c.Ingest(ctx, tacklr.KnowledgeFile{})
	errs = append(errs, err)

	// Assert
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	want := []string{"POST /v1/sessions/s1/prompt", "POST /v1/sessions/s1/resume", "POST /v1/sessions/s1/interrupt", "POST /v1/sessions/s1/close", "DELETE /v1/sessions/s1", "POST /v1/sessions/s1/renewed", "PUT /v1/sessions/s1", "GET /v1/sessions/s1/jobs", "GET /v1/sessions/s1/head", "GET /v1/sessions/s1/events after=4&limit=10", "PUT /v1/knowledge/files"}
	for i, w := range want {
		if !strings.HasPrefix(got[i], w) {
			t.Fatalf("requests %q; want %q", got, want)
		}
	}
}

// TestSocket_eachCommandGoesAsItsAction: each command of a socket goes
// to the engine as its action, and is done once the engine answers it.
func TestSocket_eachCommandGoesAsItsAction(t *testing.T) {
	t.Parallel()
	// Arrange
	actions := make(chan string, 3)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		for {
			var cmd wire.Command
			if wsjson.Read(r.Context(), conn, &cmd) != nil {
				return
			}
			actions <- cmd.Action
			_ = wsjson.Write(r.Context(), conn, wire.Message{Type: wire.MessageDone, ID: cmd.ID})
		}
	}))
	t.Cleanup(srv.Close)
	s, err := tacklr.NewClient(srv.URL, srv.Client().Transport.(*http.Transport).TLSClientConfig).Subscribe(t.Context(), "s1", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := t.Context()

	// Act
	err = errors.Join(s.Resume(ctx, session.Resume{}), s.Interrupt(ctx, session.Interrupt{}), s.CloseSession(ctx))

	// Assert
	got := []string{<-actions, <-actions, <-actions}
	if err != nil || !slices.Equal(got, []string{wire.ActionResume, wire.ActionInterrupt, wire.ActionClose}) {
		t.Fatalf("commands %v sent %q; want resume, interrupt and close", err, got)
	}
}
