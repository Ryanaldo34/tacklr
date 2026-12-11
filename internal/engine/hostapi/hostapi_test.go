package hostapi_test

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/internal/engine/hostapi"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/testtls"
	wire "github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// api is an engine over a memory ledger with an agent host registered,
// served by the host API: the client of a backend service, app, and the
// TLS the gateway and app dial with.
type api struct {
	engine  *engine.Engine
	ledger  *memory.Store
	reg     *registry.Server
	server  *hostapi.Server
	client  *tacklr.Client
	url     string
	gateway *tls.Config
	app     *tls.Config
	// stop hangs the agent host up.
	stop func()
}

// serve is the host API of an engine whose agent host is b, named acme,
// on the model at the URL provider: a profile main and an agent support
// with b's tools unless b has its own. Its gateway is the client CN=gateway,
// which names its caller in X-Caller and X-Claims.
func serve(t *testing.T, provider string, b tacklr.AgentHost) api {
	t.Helper()
	return serveQueue(t, provider, b, nil, nil)
}

// serveQueue is serve whose engine publishes on events, when set, and
// whose host API, when q is set, consumes q until the test ends, its
// caller named by the attributes subject and claims.
func serveQueue(t *testing.T, provider string, b tacklr.AgentHost, events bus.Publisher, q bus.Queue) api {
	t.Helper()
	ca := testtls.NewAuthority(t)
	reg := registry.New(registry.Config{})
	link := httptest.NewUnstartedServer(reg)
	link.EnableHTTP2 = true
	link.TLS = ca.ServerConfig(t)
	link.TLS.ClientAuth = tls.RequireAndVerifyClientCert
	link.StartTLS()
	t.Cleanup(func() {
		link.CloseClientConnections()
		link.Close()
	})
	b.Name = cmp.Or(b.Name, "acme")
	if len(b.Models) == 0 {
		b.Models = []tacklr.ModelProfile{{Name: "main", Kind: "openai", Endpoint: provider, APIKey: "sk-test", Model: "gpt-4o", Window: 8192}}
	}
	if len(b.Agents) == 0 {
		b.Agents = []tacklr.HostedAgent{{Name: "support", Default: true, Model: "main", BuiltinsDisabled: []string{"plan"}}}
		for _, tool := range b.Tools {
			b.Agents[0].Tools = append(b.Agents[0].Tools, tool.Name())
		}
	}
	hostCtx, hangUp := context.WithCancel(context.Background())
	hosted := make(chan error, 1)
	go func() {
		hosted <- tacklr.Serve(hostCtx, tacklr.Link{URL: link.URL, TLS: testtls.ClientConfig(t, ca, ca), Backoff: time.Millisecond}, b)
	}()
	stop := sync.OnceFunc(func() {
		hangUp()
		<-hosted
	})
	t.Cleanup(stop)
	if _, err := reg.Current(t.Context()); err != nil {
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
	url := "https://" + ln.Addr().String()
	app := testtls.NamedClientConfig(t, ca, ca, "app")
	return api{engine: e, ledger: L, reg: reg, server: s, client: tacklr.NewClient(url, app), url: url, gateway: testtls.NamedClientConfig(t, ca, ca, "gateway"), app: app, stop: stop}
}

// answers is a model that answers "hel", "lo" to every prompt.
func answers(t *testing.T) string {
	t.Helper()
	return openaitest.ScriptedURL(t, func([]*message.Message) openaitest.Chunk { return openaitest.Text("hel", "lo") })
}

// socket subscribes to id after after, closed with the test.
func socket(t *testing.T, c *tacklr.Client, id session.ID, after session.Seq) *tacklr.Socket {
	t.Helper()
	s, err := c.Subscribe(t.Context(), id, after)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// until reads s until done holds for an event, and returns every event
// it read.
func until(t *testing.T, s *tacklr.Socket, done func(session.Event) bool) []session.Event {
	t.Helper()
	var got []session.Event
	for ev := range s.Events() {
		got = append(got, ev)
		if done(ev) {
			return got
		}
	}
	t.Fatalf("the socket ended with %v after %+v", s.Err(), got)
	return nil
}

// ended reports whether ev ends a turn.
func ended(ev session.Event) bool {
	return ev.Type == session.EventComplete || ev.Type == session.EventError || ev.Type == session.EventCancelled
}

// logged are the events of evs the session's log has.
func logged(evs []session.Event) []session.Event {
	return slices.DeleteFunc(slices.Clone(evs), func(ev session.Event) bool { return ev.Seq == 0 })
}

// TestHostAPI_theClientDrivesASessionOverHTTPAndItsSocketToItsDeletion:
// a session created over HTTP, again with the same request as a
// redelivery would, is one session, and another request for its id is
// invalid; a prompt runs its turn, its status is complete with the
// answer, and its logged events read page by page are the ones its
// socket streamed. The Go Client renews, lists jobs, interrupts, resumes
// and closes a session, closes one from its socket, and deletes a tree,
// which ends its socket as not found. A socket to a session another
// engine process owns is unavailable with that owner, a request for a
// socket that does not upgrade is refused, and an ingest of an agent host
// with no knowledge is invalid.
func TestHostAPI_theClientDrivesASessionOverHTTPAndItsSocketToItsDeletion(t *testing.T) {
	t.Parallel()
	// Arrange
	a := serve(t, answers(t), tacklr.AgentHost{})
	ctx := t.Context()
	other, err := engine.New(engine.Config{Ledger: a.ledger, Registry: a.reg, Addr: "other"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Shutdown(context.Background()) })
	if _, err := other.CreateSession(ctx, session.Create{ID: "theirs"}); err != nil {
		t.Fatal(err)
	}
	first, firstErr := a.client.Create(ctx, session.Create{ID: "s1"})
	again, againErr := a.client.Create(ctx, session.Create{ID: "s1"})
	_, otherErr := a.client.Create(ctx, session.Create{ID: "s1", Agent: "support", AutoApprove: true})
	if _, err := a.client.Create(ctx, session.Create{ID: "s2"}); err != nil {
		t.Fatal(err)
	}
	s1, s2 := socket(t, a.client, "s1", 0), socket(t, a.client, "s2", 0)

	// Act
	promptErr := a.client.Prompt(ctx, "s1", session.Prompt{Number: 1, Text: "hi"})
	streamed := until(t, s1, ended)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.url+"/v1/sessions/s1/socket", nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := (&http.Client{Transport: &http.Transport{TLSClientConfig: a.app}}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	status, statusErr := a.client.Status(ctx, "s1")
	head, headErr := a.client.Head(ctx, "s1")
	var paged []session.Event
	page, pageErr := a.client.Events(ctx, "s1", 0, 1)
	for paged = page.Events; pageErr == nil && page.More; paged = append(paged, page.Events...) {
		page, pageErr = a.client.Events(ctx, "s1", page.Through, 0)
	}
	renewErr := a.client.Renewed(ctx, "s1", "mcp:kb")
	jobs, jobsErr := a.client.Jobs(ctx, "s1")
	interruptErr := a.client.Interrupt(ctx, "s1", session.Interrupt{})
	resumeErr := a.client.Resume(ctx, "s1", session.Resume{})
	closeErr := a.client.Close(ctx, "s1")
	closed := until(t, s1, func(ev session.Event) bool { return ev.Type == session.EventClosed })
	socketCloseErr := s2.CloseSession(ctx)
	until(t, s2, func(ev session.Event) bool { return ev.Type == session.EventClosed })
	deleteErr := a.client.Delete(ctx, "s2")
	for range s2.Events() {
	}
	afterErr := s2.Prompt(ctx, session.Prompt{Text: "hi"})
	_, owned := a.client.Subscribe(ctx, "theirs", 0)
	_, noKnowledge := a.client.Ingest(ctx, knowledge.File{Path: "/a.md", Kind: "doc"})

	// Assert
	if firstErr != nil || againErr != nil || first != "s1" || again != "s1" {
		t.Fatalf("created %q %v, again %q %v; want s1 both times", first, firstErr, again, againErr)
	}
	if r, ok := errors.AsType[*session.Rejection](otherErr); !ok || r.Kind != session.RejectInvalid || !strings.Contains(r.Text, "session s1 exists") {
		t.Fatalf("another create of s1 %v; want it invalid", otherErr)
	}
	if promptErr != nil || statusErr != nil || status.State != session.Complete || status.Result != "hello" {
		t.Fatalf("prompt %v, status %+v %v; want the turn complete with hello", promptErr, status, statusErr)
	}
	if headErr != nil || pageErr != nil || page.Through != head || !slices.EqualFunc(paged, logged(streamed), func(a, b session.Event) bool { return a.Seq == b.Seq && a.Type == b.Type && a.Content == b.Content }) {
		t.Fatalf("paged %+v through %d (head %d) %v %v; want the logged events streamed %+v", paged, page.Through, head, headErr, pageErr, logged(streamed))
	}
	if err := errors.Join(renewErr, jobsErr, interruptErr, resumeErr, closeErr, socketCloseErr, deleteErr); err != nil || len(jobs) != 0 || len(closed) == 0 {
		t.Fatalf("the commands %v, jobs %+v; want each done and none running", err, jobs)
	}
	if r, ok := errors.AsType[*session.Rejection](s2.Err()); !ok || r.Kind != session.RejectNotFound || afterErr == nil {
		t.Fatalf("the deleted session's socket ended with %v, then took a prompt: %v; want not found, and the prompt refused", s2.Err(), afterErr)
	}
	if r, ok := errors.AsType[*session.Rejection](owned); !ok || r.Kind != session.RejectUnavailable || r.Owner != "other" {
		t.Fatalf("a socket to another process's session %v; want it unavailable with its owner", owned)
	}
	if r, ok := errors.AsType[*session.Rejection](noKnowledge); !ok || r.Kind != session.RejectInvalid || res.StatusCode != http.StatusUpgradeRequired {
		t.Fatalf("an ingest with no knowledge %v, a socket not upgraded %d; want it invalid, and 426", noKnowledge, res.StatusCode)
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

// TestHostAPI_aSocketPromptsResumesAndInterruptsItsSession: a prompt on
// the socket runs a call that waits, a resume with no answer brings only
// state, and an interrupt with a cancel ends the turn cancelled; a
// delete on a socket is invalid.
func TestHostAPI_aSocketPromptsResumesAndInterruptsItsSession(t *testing.T) {
	t.Parallel()
	// Arrange
	wait := tacklr.NewTool(tacklr.ToolConfig{Name: "wait", Handler: func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}})
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("w1", "wait", `{}`))
		}
		return openaitest.Text("done")
	})
	a := serve(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{wait}})
	ctx := t.Context()
	if _, err := a.client.Create(ctx, session.Create{ID: "s1"}); err != nil {
		t.Fatal(err)
	}
	s := socket(t, a.client, "s1", 0)

	// Act
	promptErr := s.Prompt(ctx, session.Prompt{Text: "go"})
	until(t, s, func(ev session.Event) bool { return ev.Type == session.EventFunctionCall })
	resumeErr := s.Resume(ctx, session.Resume{State: map[string]any{"tier": "gold"}})
	interruptErr := s.Interrupt(ctx, session.Interrupt{Cancel: true})
	evs := until(t, s, ended)
	deleted := command(t, a, "s1", wire.Command{ID: "d1", Action: wire.ActionDelete})

	// Assert
	if promptErr != nil || resumeErr != nil || interruptErr != nil || evs[len(evs)-1].Type != session.EventCancelled {
		t.Fatalf("prompt %v, resume %v, interrupt %v, then %+v; want the turn cancelled", promptErr, resumeErr, interruptErr, evs)
	}
	if deleted.Type != wire.MessageRejected || deleted.Rejection.Kind != session.RejectInvalid {
		t.Fatalf("a delete on the socket was answered %+v; want it invalid", deleted)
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
	var asked []tacklr.Authorization
	deny := map[string]string{"prompt": "app may not prompt", "subscribe/s2": "s2 is private"}
	a := serve(t, answers(t), tacklr.AgentHost{Authorize: func(_ context.Context, az tacklr.Authorization) (tacklr.Decision, error) {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, az)
		reason := cmp.Or(deny[az.Action], deny[az.Action+"/"+az.Session])
		return tacklr.Decision{Allow: reason == "", Reason: reason}, nil
	}})
	ctx := t.Context()
	_, createErr := a.client.Create(ctx, session.Create{ID: "s1"})
	_, childErr := a.client.Create(ctx, session.Create{ID: "s2", Parent: "s1"})
	s := socket(t, a.client, "s1", 0)

	// Act
	httpErr := a.client.Prompt(ctx, "s1", session.Prompt{Text: "hi"})
	socketErr := s.Prompt(ctx, session.Prompt{Text: "hi"})
	_, subscribeErr := a.client.Subscribe(ctx, "s2", 0)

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
	a := serve(t, m, tacklr.AgentHost{Knowledge: &tacklr.Knowledge{
		Store: tacklr.KnowledgeBackend{Kind: "memory"}, Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}},
		Kinds: knowledge.KindCatalog{"doc": {Kind: "doc", IsParent: true}, "chunk": {Kind: "chunk", IsPart: true}},
	}})
	broken := serve(t, answers(t), tacklr.AgentHost{Knowledge: &tacklr.Knowledge{
		Store: tacklr.KnowledgeBackend{Kind: "postgres", DSN: "postgres://tacklr@127.0.0.1:1/none?connect_timeout=1"}, Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}},
	}})
	ctx := t.Context()
	file := knowledge.File{Path: "docs/plan.md", Kind: "doc", Title: "Plan", Parts: []knowledge.FilePart{{Kind: "chunk", Content: "launch on friday"}}}
	if _, err := a.client.Create(ctx, session.Create{ID: "s1"}); err != nil {
		t.Fatal(err)
	}
	s := socket(t, a.client, "s1", 0)

	// Act
	first, firstErr := a.client.Ingest(ctx, file)
	again, againErr := a.client.Ingest(ctx, file)
	file.Namespace = knowledge.Namespace{{Name: "org", Value: "beta"}}
	_, outside := a.client.Ingest(ctx, file)
	_, unbuilt := broken.client.Ingest(ctx, knowledge.File{Path: "/a.md", Kind: "doc"})
	promptErr := a.client.Prompt(ctx, "s1", session.Prompt{Text: "find the plan"})
	evs := until(t, s, ended)

	// Assert
	if firstErr != nil || againErr != nil || first == "" || first != again {
		t.Fatalf("ingested %q %v, again %q %v; want one record", first, firstErr, again, againErr)
	}
	if r, ok := errors.AsType[*session.Rejection](outside); !ok || r.Kind != session.RejectInvalid {
		t.Fatalf("an ingest outside the agent host's namespace %v; want it invalid", outside)
	}
	if r, ok := errors.AsType[*session.Rejection](unbuilt); !ok || r.Kind != session.RejectUnavailable {
		t.Fatalf("an ingest whose brain cannot open %v; want it unavailable", unbuilt)
	}
	i := slices.IndexFunc(evs, func(ev session.Event) bool { return ev.Seq != 0 && ev.Type == session.EventMessage })
	if promptErr != nil || i < 0 || strings.Count(evs[i].Content, first) < 2 || !strings.Contains(evs[i].Content, "launch on friday") {
		t.Fatalf("prompt %v, then %+v; want the record opened by its path and found by its text", promptErr, evs)
	}
}
