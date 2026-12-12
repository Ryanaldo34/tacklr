package tacklr

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	wire "github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/session"
)

// maxMessage is the largest socket message a Client reads.
const maxMessage = 32 << 20

// Client is an application's client of an engine's host API, over mTLS:
// it runs commands and reads over HTTP, and subscribes to a session over a
// WebSocket. A request the engine refuses fails with a
// *session.Rejection.
type Client struct {
	url    string
	http   *http.Client
	socket *http.Client
}

// NewClient is a client of the host API at base, https://host:port, whose
// TLS config, which is required, has the client's certificate, and the
// roots and server name that verify the engine.
func NewClient(base string, config *tls.Config) *Client {
	socket := config.Clone()
	socket.NextProtos = []string{"http/1.1"}
	return &Client{
		url:    strings.TrimSuffix(base, "/"),
		http:   &http.Client{Transport: &http.Transport{TLSClientConfig: config.Clone(), ForceAttemptHTTP2: true}},
		socket: &http.Client{Transport: &http.Transport{TLSClientConfig: socket}},
	}
}

// path is the path of the request of pattern, a path of
// internal/wire/hostapi, for session id.
func path(pattern string, id session.ID) string {
	return strings.Replace(pattern, "{id}", url.PathEscape(string(id)), 1)
}

// call sends the request method at the path of pattern for id with in as
// its JSON body (nil: none) and query, and decodes its result into out.
func (c *Client) call(ctx context.Context, method, pattern string, id session.ID, query url.Values, in, out any) error {
	var body bytes.Buffer
	if in != nil {
		_ = json.NewEncoder(&body).Encode(in)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.url+path(pattern, id)+"?"+query.Encode(), &body)
	if err != nil {
		return err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return rejected(res)
	}
	return json.NewDecoder(res.Body).Decode(out)
}

// rejected is the rejection res, an answer that is not a success, holds.
func rejected(res *http.Response) error {
	r := &session.Rejection{}
	if err := json.NewDecoder(res.Body).Decode(r); err != nil {
		return fmt.Errorf("tacklr: the host API answered %s: %w", res.Status, err)
	}
	return r
}

// Create creates the session req.ID, which the caller chooses, so a
// create sent again for the same session is done with the same outcome.
func (c *Client) Create(ctx context.Context, req session.Create) (session.ID, error) {
	var out wire.Created
	err := c.call(ctx, http.MethodPut, wire.PathSession, req.ID, nil, req, &out)
	return out.ID, err
}

// Prompt delivers a prompt to the session.
func (c *Client) Prompt(ctx context.Context, id session.ID, p session.Prompt) error {
	return c.call(ctx, http.MethodPost, wire.PathPrompt, id, nil, p, new(struct{}))
}

// Resume gives the session the user's answer to the ask of a call of its
// turn, its mounts and state.
func (c *Client) Resume(ctx context.Context, id session.ID, r session.Resume) error {
	return c.call(ctx, http.MethodPost, wire.PathResume, id, nil, r, new(struct{}))
}

// Interrupt interrupts the session's turn.
func (c *Client) Interrupt(ctx context.Context, id session.ID, i session.Interrupt) error {
	return c.call(ctx, http.MethodPost, wire.PathInterrupt, id, nil, i, new(struct{}))
}

// Close ends the session; its log stays until Delete.
func (c *Client) Close(ctx context.Context, id session.ID) error {
	return c.call(ctx, http.MethodPost, wire.PathClose, id, nil, nil, new(struct{}))
}

// Delete erases the tree whose root is the session root: its sessions'
// logs and States.
func (c *Client) Delete(ctx context.Context, root session.ID) error {
	return c.call(ctx, http.MethodDelete, wire.PathSession, root, nil, nil, new(struct{}))
}

// Renewed tells the session's tree that the agent host's Credentials
// hold new tokens for the credentials names: the sessions and jobs that
// wait for them (session.EventExpired) run again.
func (c *Client) Renewed(ctx context.Context, id session.ID, names ...string) error {
	return c.call(ctx, http.MethodPost, wire.PathRenewed, id, nil, wire.Renewed{Names: names}, new(struct{}))
}

// Status is the session's status.
func (c *Client) Status(ctx context.Context, id session.ID) (session.Status, error) {
	var out session.Status
	err := c.call(ctx, http.MethodGet, wire.PathSession, id, nil, nil, &out)
	return out, err
}

// Jobs is the session's running jobs and specialists, in start order.
func (c *Client) Jobs(ctx context.Context, id session.ID) ([]Job, error) {
	var out []Job
	err := c.call(ctx, http.MethodGet, wire.PathJobs, id, nil, nil, &out)
	return out, err
}

// Head is the seq of the session's last entry: Subscribe after it to
// follow the session from now.
func (c *Client) Head(ctx context.Context, id session.ID) (session.Seq, error) {
	var out wire.Head
	err := c.call(ctx, http.MethodGet, wire.PathHead, id, nil, nil, &out)
	return out.Head, err
}

// Events is a page of the session's logged events after after: those of
// at most limit entries of its log (zero: the engine's page).
func (c *Client) Events(ctx context.Context, id session.ID, after session.Seq, limit int) (session.EventPage, error) {
	var out session.EventPage
	query := url.Values{"after": {strconv.FormatUint(uint64(after), 10)}, "limit": {strconv.Itoa(limit)}}
	err := c.call(ctx, http.MethodGet, wire.PathEvents, id, query, nil, &out)
	return out, err
}

// Ingest puts f, a workspace file's record and its parts, in the agent
// host's brain, in its knowledge namespace narrowed by f.Namespace; it
// returns the record's id. The knowledge tools find the record, and name
// it by its path.
func (c *Client) Ingest(ctx context.Context, f KnowledgeFile) (string, error) {
	var out wire.Ingested
	err := c.call(ctx, http.MethodPut, wire.PathFiles, "", nil, f, &out)
	return out.ID, err
}

// Subscribe opens a socket on the session that streams its events after
// after: the logged events from its log, then each as the session emits
// it, with the model's deltas, which only a socket carries. A socket
// that closed resumes with no gap from the Seq of the last logged event it
// had. It lives until Close or ctx ends.
func (c *Client) Subscribe(ctx context.Context, id session.ID, after session.Seq) (*Socket, error) {
	u := "wss" + strings.TrimPrefix(c.url, "https") + path(wire.PathSocket, id) + "?after=" + strconv.FormatUint(uint64(after), 10)
	conn, res, err := websocket.Dial(ctx, u, &websocket.DialOptions{HTTPClient: c.socket}) //nolint:bodyclose // the socket owns the handshake answer's body
	if err != nil {
		if res != nil {
			return nil, rejected(res)
		}
		return nil, err
	}
	conn.SetReadLimit(maxMessage)
	ctx, cancel := context.WithCancel(ctx)
	s := &Socket{conn: conn, cancel: cancel, events: make(chan session.Event), replies: map[string]chan *session.Rejection{}, done: make(chan struct{}), wake: make(chan struct{}, 1)}
	go s.read(ctx)
	go s.pump(ctx)
	return s, nil
}

// socketDeltas is how many deltas a socket's reader of Events can be
// behind before it misses them, as the engine's subscribers do.
const socketDeltas = 256

// Socket is a subscription to a session, on which its commands go too.
type Socket struct {
	conn   *websocket.Conn
	cancel context.CancelFunc
	events chan session.Event
	done   chan struct{}
	err    error

	mu      sync.Mutex
	next    int
	replies map[string]chan *session.Rejection

	qmu    sync.Mutex
	queue  []session.Event
	deltas int
	ended  bool
	wake   chan struct{}
}

// read queues the socket's events for Events and passes its commands'
// answers to the commands that wait, until the socket ends. It never
// waits on Events being read, so a command's answer always arrives.
func (s *Socket) read(ctx context.Context) {
	defer func() {
		close(s.done)
		s.qmu.Lock()
		s.ended = true
		s.qmu.Unlock()
		s.signal()
	}()
	for {
		var m wire.Message
		if err := wsjson.Read(ctx, s.conn, &m); err != nil {
			if websocket.CloseStatus(err) != websocket.StatusNormalClosure && ctx.Err() == nil {
				s.err = err
			}
			return
		}
		switch {
		case m.Type == wire.MessageEvent:
			s.enqueue(*m.Event)
		case m.ID == "":
			s.err = m.Rejection
		default:
			s.mu.Lock()
			reply := s.replies[m.ID]
			delete(s.replies, m.ID)
			s.mu.Unlock()
			reply <- m.Rejection
		}
	}
}

// enqueue queues ev for Events: a logged event always, a live one
// (session.Event.Live) unless socketDeltas of them wait.
func (s *Socket) enqueue(ev session.Event) {
	s.qmu.Lock()
	if live := ev.Live(); !live || s.deltas < socketDeltas {
		s.queue = append(s.queue, ev)
		if live {
			s.deltas++
		}
	}
	s.qmu.Unlock()
	s.signal()
}

// signal wakes pump.
func (s *Socket) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// pump sends the queued events to Events, in order, and closes it once
// the socket ended and none wait.
func (s *Socket) pump(ctx context.Context) {
	defer close(s.events)
	for range s.wake {
		s.qmu.Lock()
		queued, ended := s.queue, s.ended
		s.queue = nil
		s.qmu.Unlock()
		for _, ev := range queued {
			select {
			case s.events <- ev:
			case <-ctx.Done():
				return
			}
			if ev.Live() {
				s.qmu.Lock()
				s.deltas--
				s.qmu.Unlock()
			}
		}
		if ended {
			return
		}
	}
}

// Events are the session's events: a logged one has its Seq, a delta
// none. A reader socketDeltas deltas behind misses deltas, never logged
// events; commands never wait on Events being read. The channel closes
// when the socket ends; Err says why.
func (s *Socket) Events() <-chan session.Event { return s.events }

// Err is why Events closed: nil when the socket was closed, else the
// *session.Rejection of a session that is gone, or the connection's
// error. Call it after Events closes.
func (s *Socket) Err() error { return s.err }

// Close closes the socket.
func (s *Socket) Close() error {
	s.cancel()
	return s.conn.Close(websocket.StatusNormalClosure, "")
}

// Prompt delivers a prompt to the session.
func (s *Socket) Prompt(ctx context.Context, p session.Prompt) error {
	return s.send(ctx, wire.Command{Action: wire.ActionPrompt, Prompt: p})
}

// Resume gives the session the user's answer to the ask of a call.
func (s *Socket) Resume(ctx context.Context, r session.Resume) error {
	return s.send(ctx, wire.Command{Action: wire.ActionResume, Resume: r})
}

// Interrupt interrupts the session's turn.
func (s *Socket) Interrupt(ctx context.Context, i session.Interrupt) error {
	return s.send(ctx, wire.Command{Action: wire.ActionInterrupt, Interrupt: i})
}

// CloseSession ends the session.
func (s *Socket) CloseSession(ctx context.Context) error {
	return s.send(ctx, wire.Command{Action: wire.ActionClose})
}

// send sends cmd on the socket and waits for its answer: nil once it is
// done, its rejection, or the socket's end. The events before the answer
// wait in Events.
func (s *Socket) send(ctx context.Context, cmd wire.Command) error {
	reply := make(chan *session.Rejection, 1)
	s.mu.Lock()
	s.next++
	cmd.ID = strconv.Itoa(s.next)
	s.replies[cmd.ID] = reply
	s.mu.Unlock()
	if err := wsjson.Write(ctx, s.conn, cmd); err != nil {
		return err
	}
	select {
	case r := <-reply:
		if r != nil {
			return r
		}
		return nil
	case <-s.done:
		return fmt.Errorf("tacklr: the socket closed: %w", s.err)
	case <-ctx.Done():
		return ctx.Err()
	}
}
