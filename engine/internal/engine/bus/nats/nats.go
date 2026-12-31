// Package nats is the engine's bus adapter for NATS JetStream: commands
// from a durable pull consumer of a stream (Queue) and events published
// to a stream's subjects (Topic), over a hand-written client of the NATS
// protocol: one connection, which a call that finds it gone dials again.
package nats

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
)

// Config is where the adapter reaches NATS. It is infrastructure
// configuration.
type Config struct {
	// URL is the server: nats://host:port, or tls://host:port for TLS
	// from the start; a server that requires TLS gets it either way.
	URL string `json:"url"`
	// User and Password, or Token, authenticate the connection when set.
	User     string `json:"user,omitempty"`
	Password string `json:"password,omitempty"`
	Token    string `json:"token,omitempty"`
	// TLS configures TLS: its roots, and its client certificate for
	// mTLS. Nil verifies the server with the system's roots.
	TLS *tls.Config `json:"-"`
	// Subject is the prefix of the subjects of events: an event is
	// published to Subject.<key>, the token of the root of its
	// session's tree, which a stream captures (Subject.>).
	Subject string `json:"subject,omitempty"`
	// Stream and Consumer are the stream of commands and its durable
	// pull consumer, with explicit acks; producers send each command with
	// a Nats-Msg-Id of its id.
	Stream   string `json:"stream,omitempty"`
	Consumer string `json:"consumer,omitempty"`
	// Batch is the most commands a receive returns; zero is 10.
	Batch int `json:"batch,omitempty"`
	// Wait is how long a receive waits for a command; zero waits 20
	// seconds.
	Wait time.Duration `json:"wait,omitempty"`
	// Timeout bounds each request's answer, beyond a receive's Wait: a
	// connection that does not answer in time is closed, and the next
	// call dials again. Zero is 10 seconds.
	Timeout time.Duration `json:"timeout,omitempty"`
}

// Error is an error JetStream answered.
type Error struct {
	Code        int    `json:"code"`
	ErrCode     int    `json:"err_code"`
	Description string `json:"description"`
}

func (e *Error) Error() string {
	return fmt.Sprintf("nats: jetstream %d (%d): %s", e.Code, e.ErrCode, e.Description)
}

// client holds the adapter's connection.
type client struct {
	cfg Config

	mu sync.Mutex
	c  *conn
}

// get is the connection, dialed when there is none or it ended.
func (cl *client) get(ctx context.Context) (*conn, error) {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	if cl.c == nil || cl.c.closed() {
		c, err := dial(ctx, cl.cfg)
		if err != nil {
			return nil, err
		}
		cl.c = c
	}
	return cl.c, nil
}

// timeout is how long a request waits for its answer.
func (cl *client) timeout() time.Duration { return cmp.Or(cl.cfg.Timeout, 10*time.Second) }

// Close closes the connection.
func (cl *client) Close() error {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	if cl.c == nil {
		return nil
	}
	return cl.c.nc.Close()
}

// Topic publishes events to JetStream.
type Topic struct{ client }

// NewTopic is the topic of cfg. It does no I/O.
func NewTopic(cfg Config) *Topic { return &Topic{client{cfg: cfg}} }

// Publish publishes msgs to Subject.<Key> with their ID as Nats-Msg-Id,
// pipelined, and returns once the stream acknowledged each, in order: n
// is how many it acknowledged before the first it did not. It fails with
// the stream's *Error, with no stream for the subject, or with the
// connection's error.
func (t *Topic) Publish(ctx context.Context, msgs []bus.Message) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, t.timeout())
	defer cancel()
	c, err := t.get(ctx)
	if err != nil {
		return 0, err
	}
	sub, subject, acks, end := c.request(len(msgs))
	defer end()
	parts := make([]string, 1, 2*len(msgs)+1)
	parts[0] = sub
	for _, m := range msgs {
		header := "NATS/1.0\r\nNats-Msg-Id: " + m.ID + "\r\n\r\n"
		parts = append(parts, fmt.Sprintf("HPUB %s.%s %s %d %d\r\n%s", t.cfg.Subject, m.Key, subject, len(header), len(header)+len(m.Body), header), string(m.Body)+"\r\n")
	}
	c.write(ctx, parts...)
	for i := range msgs {
		select {
		case m := <-acks:
			if err := ackError(m); err != nil {
				return i, err
			}
		case <-c.done:
			return i, c.failed()
		case <-ctx.Done():
			c.end(ctx.Err())
			return i, ctx.Err()
		}
	}
	return len(msgs), nil
}

// ackError is the error of a publish's acknowledgment m: none for an ack.
func ackError(m msg) error {
	if m.status != "" {
		return fmt.Errorf("nats: the publish was answered %s: no stream takes its subject", m.status)
	}
	var ack struct {
		Error *Error `json:"error"`
	}
	if err := json.Unmarshal(m.data, &ack); err != nil {
		return fmt.Errorf("nats: a publish ack %q: %w", m.data, err)
	}
	if ack.Error != nil {
		return ack.Error
	}
	return nil
}

// Queue receives commands from a JetStream pull consumer.
type Queue struct{ client }

// NewQueue is the queue of cfg. It does no I/O.
func NewQueue(cfg Config) *Queue { return &Queue{client{cfg: cfg}} }

// Receive returns the commands the consumer has now, up to Batch; with
// none, it waits up to Wait for one. Each delivery's attributes are its
// headers, and its receipt its ack subject. It fails with the consumer's
// status, or the connection's error.
func (q *Queue) Receive(ctx context.Context) ([]bus.Delivery, error) {
	wait := cmp.Or(q.cfg.Wait, 20*time.Second)
	ctx, cancel := context.WithTimeout(ctx, wait+q.timeout())
	defer cancel()
	c, err := q.get(ctx)
	if err != nil {
		return nil, err
	}
	batch := cmp.Or(q.cfg.Batch, 10)
	ds, err := q.pull(ctx, c, `{"batch":`+strconv.Itoa(batch)+`,"no_wait":true}`, batch)
	if err != nil || len(ds) > 0 {
		return ds, err
	}
	return q.pull(ctx, c, `{"batch":1,"expires":`+strconv.FormatInt(wait.Nanoseconds(), 10)+`}`, 1)
}

// pull sends the pull request req, for up to n messages, and returns the
// messages it delivers until it ends: n of them, or a status that ends
// the request (404 no messages, 408 timeout).
func (q *Queue) pull(ctx context.Context, c *conn, req string, n int) ([]bus.Delivery, error) {
	sub, reply, in, end := c.request(n + 1)
	defer end()
	api := "$JS.API.CONSUMER.MSG.NEXT." + q.cfg.Stream + "." + q.cfg.Consumer
	c.write(ctx, sub, fmt.Sprintf("PUB %s %s %d\r\n%s\r\n", api, reply, len(req), req))
	var out []bus.Delivery
	for len(out) < n {
		select {
		case m := <-in:
			switch {
			case m.status == "404" || m.status == "408":
				return out, nil
			case m.status != "":
				return out, fmt.Errorf("nats: the consumer %s answered %s %s", q.cfg.Consumer, m.status, m.description)
			}
			out = append(out, bus.Delivery{Body: m.data, Attributes: m.header, Receipt: m.reply})
		case <-c.done:
			return nil, c.failed()
		case <-ctx.Done():
			c.end(ctx.Err())
			return nil, ctx.Err()
		}
	}
	return out, nil
}

// Ack acknowledges ds, each with a reply subject, and returns once the
// consumer confirmed each: JetStream has removed them. It fails with a
// status the consumer answered, or the connection's error.
func (q *Queue) Ack(ctx context.Context, ds []bus.Delivery) error {
	ctx, cancel := context.WithTimeout(ctx, q.timeout())
	defer cancel()
	c, err := q.get(ctx)
	if err != nil || len(ds) == 0 {
		return err
	}
	sub, reply, in, end := c.request(len(ds))
	defer end()
	parts := make([]string, 1, len(ds)+1)
	parts[0] = sub
	for _, d := range ds {
		parts = append(parts, "PUB "+d.Receipt+" "+reply+" 4\r\n+ACK\r\n")
	}
	c.write(ctx, parts...)
	for range ds {
		select {
		case m := <-in:
			if m.status != "" {
				return fmt.Errorf("nats: the consumer %s answered an ack %s %s", q.cfg.Consumer, m.status, m.description)
			}
		case <-c.done:
			return c.failed()
		case <-ctx.Done():
			c.end(ctx.Err())
			return ctx.Err()
		}
	}
	return nil
}
