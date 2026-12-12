package hostapi_test

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/internal/engine/hostapi"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	wire "github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// api is an engine over a memory ledger with an agent host registered,
// served by the host API at url: the TLS the gateway and a backend
// service, app, dial with.
type api struct {
	engine  *engine.Engine
	ledger  *memory.Store
	reg     *registry.Server
	server  *hostapi.Server
	url     string
	gateway *tls.Config
	app     *tls.Config
}

// serve is the host API of an engine whose agent host registered m with
// secrets s, serving the streams the engine opens with host. Its gateway
// is the client CN=gateway, which names its caller in X-Caller and
// X-Claims.
func serve(t *testing.T, m agenthost.Manifest, s agenthost.Secrets, host registrytest.Tools) api {
	t.Helper()
	return serveQueue(t, m, s, host, nil, nil)
}

// serveQueue is serve whose engine publishes on events, when set, and
// whose host API, when q is set, consumes q until the test ends, its
// caller named by the attributes subject and claims.
func serveQueue(t *testing.T, m agenthost.Manifest, secrets agenthost.Secrets, host registrytest.Tools, events bus.Publisher, q bus.Queue) api {
	t.Helper()
	ca := tlstest.NewAuthority(t)
	reg := registry.New(registry.Config{})
	if _, err := registrytest.Register(t, reg, m, secrets, host.Serve); err != nil {
		t.Fatal(err)
	}
	L := memory.New()
	e, err := engine.New(engine.Config{Ledger: L, Registry: reg, Addr: "proc", Backoff: 5 * time.Millisecond, Bus: events})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := hostapi.New(hostapi.Config{
		Engine: e, TLS: ca.ServerConfig(t), Gateways: []string{"CN=gateway"}, SubjectHeader: "X-Caller", ClaimsHeader: "X-Claims",
		Queue: q, SubjectAttribute: "subject", ClaimsAttribute: "claims", Backoff: time.Millisecond,
	})
	if q != nil {
		consuming, stopConsuming := context.WithCancel(context.Background())
		consumed := make(chan error, 1)
		go func() { consumed <- s.Consume(consuming) }()
		t.Cleanup(func() {
			stopConsuming()
			if err := <-consumed; !errors.Is(err, context.Canceled) {
				t.Errorf("consume ended with %v; want its context's end", err)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- s.Serve(ctx, ln) }()
	t.Cleanup(func() {
		cancel()
		if err := <-served; !errors.Is(err, context.Canceled) {
			t.Errorf("serve ended with %v; want its context's end", err)
		}
	})
	return api{engine: e, ledger: L, reg: reg, server: s, url: "https://" + ln.Addr().String(), gateway: tlstest.NamedClientConfig(t, ca, ca, "gateway"), app: tlstest.NamedClientConfig(t, ca, ca, "app")}
}

// do sends app's request method at the path of pattern for session id,
// with query and in as its JSON body (nil: none), and decodes its result
// into out. It fails with the *session.Rejection the host API answered.
func (a api) do(t *testing.T, method, pattern string, id session.ID, query url.Values, in, out any) error {
	t.Helper()
	var body bytes.Buffer
	if in != nil {
		_ = json.NewEncoder(&body).Encode(in)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, a.url+strings.Replace(pattern, "{id}", string(id), 1)+"?"+query.Encode(), &body)
	if err != nil {
		t.Fatal(err)
	}
	res, err := (&http.Client{Transport: &http.Transport{TLSClientConfig: a.app}}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		r := &session.Rejection{}
		if err := json.NewDecoder(res.Body).Decode(r); err != nil {
			t.Fatalf("the host API answered %s: %v", res.Status, err)
		}
		return r
	}
	if out == nil {
		out = new(struct{})
	}
	return json.NewDecoder(res.Body).Decode(out)
}

// socket is app's socket of a session: the events it read and holds
// until until takes them, and the rejection that ended its events.
type socket struct {
	conn   *websocket.Conn
	events []session.Event
	sent   int
	err    *session.Rejection
}

// subscribe opens app's socket of id after after, closed with the test; it
// fails with the rejection the host API answered.
func (a api) subscribe(t *testing.T, id session.ID, after session.Seq) (*socket, error) {
	t.Helper()
	conn, res, err := websocket.Dial(t.Context(), "wss"+strings.TrimPrefix(a.url, "https")+strings.Replace(wire.PathSocket, "{id}", string(id), 1)+"?after="+strconv.FormatUint(uint64(after), 10), &websocket.DialOptions{HTTPClient: &http.Client{Transport: &http.Transport{TLSClientConfig: a.app}}}) //nolint:bodyclose // the socket owns the handshake answer's body
	if err != nil {
		r := &session.Rejection{}
		if res == nil || json.NewDecoder(res.Body).Decode(r) != nil {
			t.Fatal(err)
		}
		return nil, r
	}
	conn.SetReadLimit(32 << 20)
	t.Cleanup(func() { _ = conn.CloseNow() })
	return &socket{conn: conn}, nil
}

// opened is app's socket of id from its start.
func (a api) opened(t *testing.T, id session.ID) *socket {
	t.Helper()
	s, err := a.subscribe(t, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// read reads the socket's next message, and reports false once the
// socket closed: an event is held for until, and a rejection with no id
// ends the socket's events.
func (s *socket) read(t *testing.T) (wire.Message, bool) {
	t.Helper()
	var m wire.Message
	if err := wsjson.Read(t.Context(), s.conn, &m); err != nil {
		return m, false
	}
	switch {
	case m.Type == wire.MessageEvent:
		s.events = append(s.events, *m.Event)
	case m.ID == "":
		s.err = m.Rejection
	}
	return m, true
}

// send sends c on the socket and is its answer: nil once it is done, else
// its rejection.
func (s *socket) send(t *testing.T, c wire.Command) error {
	t.Helper()
	s.sent++
	c.ID = strconv.Itoa(s.sent)
	if err := wsjson.Write(t.Context(), s.conn, c); err != nil {
		return err
	}
	for {
		m, ok := s.read(t)
		switch {
		case !ok:
			return fmt.Errorf("the socket closed before command %s was answered", c.ID)
		case m.ID == c.ID && m.Rejection != nil:
			return m.Rejection
		case m.ID == c.ID:
			return nil
		}
	}
}

// until takes the socket's events until done holds for one, and returns
// every event it took.
func (s *socket) until(t *testing.T, done func(session.Event) bool) []session.Event {
	t.Helper()
	var got []session.Event
	for {
		for len(s.events) > 0 {
			ev := s.events[0]
			s.events = s.events[1:]
			got = append(got, ev)
			if done(ev) {
				return got
			}
		}
		if _, ok := s.read(t); !ok {
			t.Fatalf("the socket closed with %v after %+v", s.err, got)
		}
	}
}

// drain reads the socket until it closes, and is the rejection that
// ended its events.
func (s *socket) drain(t *testing.T) *session.Rejection {
	t.Helper()
	for {
		if _, ok := s.read(t); !ok {
			return s.err
		}
	}
}

// answers is a model that answers "hel", "lo" to every prompt.
func answers(t *testing.T) string {
	t.Helper()
	return openaitest.ScriptedURL(t, func([]*message.Message) openaitest.Chunk { return openaitest.Text("hel", "lo") })
}

// ended reports whether ev ends a turn.
func ended(ev session.Event) bool {
	return ev.Type == session.EventComplete || ev.Type == session.EventError || ev.Type == session.EventCancelled
}

// logged are the events of evs the session's log has.
func logged(evs []session.Event) []session.Event {
	return slices.DeleteFunc(slices.Clone(evs), func(ev session.Event) bool { return ev.Seq == 0 })
}

// authorizing is an agent host that answers its authorize hook with
// decide.
func authorizing(decide func(agenthost.Authorize) agenthost.Decision) (agenthost.Manifest, registrytest.Tools) {
	m := registrytest.Manifest()
	m.HostHooks.Authorize = true
	return m, registrytest.Tools{Hooks: func(e agenthost.Envelope) (any, *agenthost.Error) {
		var az agenthost.Authorize
		_ = e.Decode(&az)
		return decide(az), nil
	}}
}

// TestHostAPI_aSessionIsDrivenOverHTTPAndItsSocketToItsDeletion: a
// session created over HTTP, again with the same request as a redelivery
// would, is one session, and another request for its id is invalid; a
// prompt runs its turn, its status is complete with the answer, and its
// logged events read page by page are the ones its socket streamed. Its
// renewal, jobs, interrupt and resume go over HTTP and its socket, it
// closes over HTTP, another closes from its socket, and a deleted tree
// ends its socket as not found. A socket to a session another engine
// process owns is unavailable with that owner, a request for a socket
// that does not upgrade is refused, a delete on a socket and an ingest of
// an agent host with no knowledge are invalid.
func TestHostAPI_aSessionIsDrivenOverHTTPAndItsSocketToItsDeletion(t *testing.T) {
	t.Parallel()
	// Arrange
	a := serve(t, registrytest.Manifest(), registrytest.Secrets(answers(t)), registrytest.Tools{})
	ctx := t.Context()
	other, err := engine.New(engine.Config{Ledger: a.ledger, Registry: a.reg, Addr: "other"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Shutdown(context.Background()) })
	if _, err := other.CreateSession(ctx, session.Create{ID: "theirs"}); err != nil {
		t.Fatal(err)
	}
	var first, again wire.Created
	firstErr := a.do(t, http.MethodPut, wire.PathSession, "s1", nil, session.Create{ID: "s1"}, &first)
	againErr := a.do(t, http.MethodPut, wire.PathSession, "s1", nil, session.Create{ID: "s1"}, &again)
	otherErr := a.do(t, http.MethodPut, wire.PathSession, "s1", nil, session.Create{ID: "s1", Agent: "support", AutoApprove: true}, nil)
	if err := a.do(t, http.MethodPut, wire.PathSession, "s2", nil, session.Create{ID: "s2"}, nil); err != nil {
		t.Fatal(err)
	}
	s1, s2 := a.opened(t, "s1"), a.opened(t, "s2")

	// Act
	promptErr := a.do(t, http.MethodPost, wire.PathPrompt, "s1", nil, session.Prompt{Number: 1, Text: "hi"}, nil)
	streamed := s1.until(t, ended)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.url+"/v1/sessions/s1/socket", nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := (&http.Client{Transport: &http.Transport{TLSClientConfig: a.app}}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	var status session.Status
	statusErr := a.do(t, http.MethodGet, wire.PathSession, "s1", nil, nil, &status)
	var head wire.Head
	headErr := a.do(t, http.MethodGet, wire.PathHead, "s1", nil, nil, &head)
	var page session.EventPage
	var paged []session.Event
	pageErr := a.do(t, http.MethodGet, wire.PathEvents, "s1", url.Values{"after": {"0"}, "limit": {"1"}}, nil, &page)
	for paged = page.Events; pageErr == nil && page.More; paged = append(paged, page.Events...) {
		pageErr = a.do(t, http.MethodGet, wire.PathEvents, "s1", url.Values{"after": {strconv.FormatUint(uint64(page.Through), 10)}}, nil, &page)
	}
	renewErr := a.do(t, http.MethodPost, wire.PathRenewed, "s1", nil, wire.Renewed{Names: []string{"mcp:kb"}}, nil)
	var jobs []json.RawMessage
	jobsErr := a.do(t, http.MethodGet, wire.PathJobs, "s1", nil, nil, &jobs)
	interruptErr := a.do(t, http.MethodPost, wire.PathInterrupt, "s1", nil, session.Interrupt{}, nil)
	resumeErr := a.do(t, http.MethodPost, wire.PathResume, "s1", nil, session.Resume{}, nil)
	socketResumeErr := s1.send(t, wire.Command{Action: wire.ActionResume})
	socketInterruptErr := s1.send(t, wire.Command{Action: wire.ActionInterrupt})
	deleted := command(t, a, "s1", wire.Command{ID: "d1", Action: wire.ActionDelete})
	closeErr := a.do(t, http.MethodPost, wire.PathClose, "s1", nil, nil, nil)
	closed := s1.until(t, func(ev session.Event) bool { return ev.Type == session.EventClosed })
	socketCloseErr := s2.send(t, wire.Command{Action: wire.ActionClose})
	s2.until(t, func(ev session.Event) bool { return ev.Type == session.EventClosed })
	deleteErr := a.do(t, http.MethodDelete, wire.PathSession, "s2", nil, nil, nil)
	gone := s2.drain(t)
	_, owned := a.subscribe(t, "theirs", 0)
	noKnowledge := a.do(t, http.MethodPut, wire.PathFiles, "", nil, knowledge.File{Path: "/a.md", Kind: "doc"}, nil)

	// Assert
	if firstErr != nil || againErr != nil || first.ID != "s1" || again.ID != "s1" {
		t.Fatalf("created %q %v, again %q %v; want s1 both times", first.ID, firstErr, again.ID, againErr)
	}
	if r, ok := errors.AsType[*session.Rejection](otherErr); !ok || r.Kind != session.RejectInvalid || !strings.Contains(r.Text, "session s1 exists") {
		t.Fatalf("another create of s1 %v; want it invalid", otherErr)
	}
	if promptErr != nil || statusErr != nil || status.State != session.Complete || status.Result != "hello" {
		t.Fatalf("prompt %v, status %+v %v; want the turn complete with hello", promptErr, status, statusErr)
	}
	if headErr != nil || pageErr != nil || page.Through != head.Head || !slices.EqualFunc(paged, logged(streamed), func(a, b session.Event) bool { return a.Seq == b.Seq && a.Type == b.Type && a.Content == b.Content }) {
		t.Fatalf("paged %+v through %d (head %d) %v %v; want the logged events streamed %+v", paged, page.Through, head.Head, headErr, pageErr, logged(streamed))
	}
	if err := errors.Join(renewErr, jobsErr, interruptErr, resumeErr, socketResumeErr, socketInterruptErr, closeErr, socketCloseErr, deleteErr); err != nil || len(jobs) != 0 || len(closed) == 0 {
		t.Fatalf("the commands %v, jobs %s; want each done and none running", err, jobs)
	}
	if gone == nil || gone.Kind != session.RejectNotFound {
		t.Fatalf("the deleted session's socket ended with %v; want not found", gone)
	}
	if r, ok := errors.AsType[*session.Rejection](owned); !ok || r.Kind != session.RejectUnavailable || r.Owner != "other" {
		t.Fatalf("a socket to another process's session %v; want it unavailable with its owner", owned)
	}
	if r, ok := errors.AsType[*session.Rejection](noKnowledge); !ok || r.Kind != session.RejectInvalid || res.StatusCode != http.StatusUpgradeRequired {
		t.Fatalf("an ingest with no knowledge %v, a socket not upgraded %d; want it invalid, and 426", noKnowledge, res.StatusCode)
	}
	if deleted.Type != wire.MessageRejected || deleted.Rejection.Kind != session.RejectInvalid {
		t.Fatalf("a delete on a socket was answered %+v; want it invalid", deleted)
	}
}

// command sends c on a socket of session id and returns its answer.
func command(t *testing.T, a api, id session.ID, c wire.Command) wire.Message {
	t.Helper()
	conn, _, err := websocket.Dial(t.Context(), "wss"+strings.TrimPrefix(a.url, "https")+"/v1/sessions/"+string(id)+"/socket", &websocket.DialOptions{HTTPClient: &http.Client{Transport: &http.Transport{TLSClientConfig: a.app}}}) //nolint:bodyclose // the socket owns the handshake answer's body
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if err := wsjson.Write(t.Context(), conn, c); err != nil {
		t.Fatal(err)
	}
	for {
		var m wire.Message
		if err := wsjson.Read(t.Context(), conn, &m); err != nil {
			t.Fatal(err)
		}
		if m.ID == c.ID {
			return m
		}
	}
}

// TestHostAPI_theAgentHostsAuthorizeDecidesEveryRequest: the agent host's
// authorize hook gets each request's caller, action, session and root,
// and its denial is unauthorized with its reason, over HTTP, for a
// subscription and for a command on a socket.
func TestHostAPI_theAgentHostsAuthorizeDecidesEveryRequest(t *testing.T) {
	t.Parallel()
	// Arrange
	var mu sync.Mutex
	var asked []agenthost.Authorize
	deny := map[string]string{"prompt": "app may not prompt", "subscribe/s2": "s2 is private"}
	m, host := authorizing(func(az agenthost.Authorize) agenthost.Decision {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, az)
		reason := cmp.Or(deny[az.Action], deny[az.Action+"/"+az.Session])
		return agenthost.Decision{Allow: reason == "", Reason: reason}
	})
	a := serve(t, m, registrytest.Secrets(answers(t)), host)
	createErr := a.do(t, http.MethodPut, wire.PathSession, "s1", nil, session.Create{ID: "s1"}, nil)
	childErr := a.do(t, http.MethodPut, wire.PathSession, "s2", nil, session.Create{ID: "s2", Parent: "s1"}, nil)
	s := a.opened(t, "s1")

	// Act
	httpErr := a.do(t, http.MethodPost, wire.PathPrompt, "s1", nil, session.Prompt{Text: "hi"}, nil)
	socketErr := s.send(t, wire.Command{Action: wire.ActionPrompt, Prompt: session.Prompt{Text: "hi"}})
	_, subscribeErr := a.subscribe(t, "s2", 0)

	// Assert
	if createErr != nil || childErr != nil {
		t.Fatalf("create %v, child %v; want both allowed", createErr, childErr)
	}
	for _, c := range []struct {
		err  error
		want string
	}{{httpErr, "app may not prompt"}, {socketErr, "app may not prompt"}, {subscribeErr, "s2 is private"}} {
		if r, ok := errors.AsType[*session.Rejection](c.err); !ok || r.Kind != session.RejectUnauthorized || r.Error() != "unauthorized: "+c.want {
			t.Fatalf("denied %v; want it unauthorized: %s", c.err, c.want)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	child := asked[1]
	if child.Caller.Subject != "CN=app" || child.Action != "create" || child.Session != "s2" || child.Root != "s1" {
		t.Fatalf("the child's create asked %+v; want app creating s2 under the root s1", child)
	}
}

// TestHostAPI_anIngestedFileIsFoundByTheKnowledgeTools: a file put through
// the host API, twice as a redelivery would, is one record in the agent
// host's brain, which the model opens by its path and finds by its text;
// a file outside the agent host's namespace is invalid, and one for a
// brain the engine cannot open is unavailable.
func TestHostAPI_anIngestedFileIsFoundByTheKnowledgeTools(t *testing.T) {
	t.Parallel()
	// Arrange
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if len(openaitest.ToolResults(msgs)) == 0 {
			return openaitest.Calls(openaitest.Call("o1", "open", `{"ref":"/docs/plan.md"}`), openaitest.Call("q1", "search", `{"query":"friday"}`))
		}
		return openaitest.Text(strings.Join(openaitest.ToolResults(msgs), "\n"))
	})
	acme := knowledge.Namespace{{Name: "org", Value: "acme"}}
	known := registrytest.Manifest("open", "search")
	known.Knowledge = &agenthost.Knowledge{Store: agenthost.Backend{Kind: "memory"}, Namespace: acme,
		Kinds: knowledge.KindCatalog{"doc": {Kind: "doc", IsParent: true}, "chunk": {Kind: "chunk", IsPart: true}}}
	secrets := registrytest.Secrets(m)
	secrets.Brain = &agenthost.BrainSecrets{}
	a := serve(t, known, secrets, registrytest.Tools{Tools: map[string]func(registrytest.Call){
		"open": knows(agenthost.TypeKnowledgeOpen), "search": knows(agenthost.TypeKnowledgeSearch),
	}})
	unreachable := registrytest.Manifest()
	unreachable.Knowledge = &agenthost.Knowledge{Store: agenthost.Backend{Kind: "postgres"}, Namespace: acme}
	secrets = registrytest.Secrets(answers(t))
	secrets.Brain = &agenthost.BrainSecrets{Store: agenthost.DSN{DSN: "postgres://tacklr@127.0.0.1:1/none?connect_timeout=1"}}
	broken := serve(t, unreachable, secrets, registrytest.Tools{})
	file := knowledge.File{Path: "docs/plan.md", Kind: "doc", Title: "Plan", Parts: []knowledge.FilePart{{Kind: "chunk", Content: "launch on friday"}}}
	if err := a.do(t, http.MethodPut, wire.PathSession, "s1", nil, session.Create{ID: "s1"}, nil); err != nil {
		t.Fatal(err)
	}
	s := a.opened(t, "s1")

	// Act
	var first, again wire.Ingested
	firstErr := a.do(t, http.MethodPut, wire.PathFiles, "", nil, file, &first)
	againErr := a.do(t, http.MethodPut, wire.PathFiles, "", nil, file, &again)
	file.Namespace = knowledge.Namespace{{Name: "org", Value: "beta"}}
	outside := a.do(t, http.MethodPut, wire.PathFiles, "", nil, file, nil)
	unbuilt := broken.do(t, http.MethodPut, wire.PathFiles, "", nil, knowledge.File{Path: "/a.md", Kind: "doc"}, nil)
	promptErr := a.do(t, http.MethodPost, wire.PathPrompt, "s1", nil, session.Prompt{Text: "find the plan"}, nil)
	evs := s.until(t, ended)

	// Assert
	if firstErr != nil || againErr != nil || first.ID == "" || first != again {
		t.Fatalf("ingested %q %v, again %q %v; want one record", first.ID, firstErr, again.ID, againErr)
	}
	if r, ok := errors.AsType[*session.Rejection](outside); !ok || r.Kind != session.RejectInvalid {
		t.Fatalf("an ingest outside the agent host's namespace %v; want it invalid", outside)
	}
	if r, ok := errors.AsType[*session.Rejection](unbuilt); !ok || r.Kind != session.RejectUnavailable {
		t.Fatalf("an ingest whose brain cannot open %v; want it unavailable", unbuilt)
	}
	i := slices.IndexFunc(evs, func(ev session.Event) bool { return ev.Seq != 0 && ev.Type == session.EventMessage })
	if promptErr != nil || i < 0 || strings.Count(evs[i].Content, first.ID) < 2 || !strings.Contains(evs[i].Content, "launch on friday") {
		t.Fatalf("prompt %v, then %+v; want the record opened by its path and found by its text", promptErr, evs)
	}
}

// knows is a knowledge tool of the agent host: it sends the hook typ with
// its call's arguments as the hook's body, and ends its call with the
// hook's result.
func knows(typ string) func(registrytest.Call) {
	return func(c registrytest.Call) {
		var got json.RawMessage
		if _, err := c.Ask("", typ, json.RawMessage(c.Call.Arguments), &got); err != nil {
			_, _ = c.End(agenthost.End{Error: agenthost.ErrorOf(err)})
			return
		}
		_, _ = c.End(agenthost.End{Output: string(got)})
	}
}
