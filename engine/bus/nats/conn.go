package nats

import (
	"bufio"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// msg is a message the server delivered: its subscription's id, its
// subject, its reply subject,
// the status code and description of its header block, its headers by
// their names as sent, and its payload.
type msg struct {
	sid, subject, reply string
	status, description string
	header              map[string]string
	data                []byte
}

// conn is one connection to a NATS server: one reader goroutine delivers
// each message to the channel of its subscription, a request's inbox,
// and answers the server's pings.
type conn struct {
	nc    net.Conn
	inbox string
	next  atomic.Uint64

	wmu sync.Mutex
	w   *bufio.Writer

	mu      sync.Mutex
	pending map[string]chan msg
	pongs   []chan struct{}
	done    chan struct{}
	err     error
}

// info is the part of the server's INFO the client reads.
type info struct {
	TLSRequired bool `json:"tls_required"`
}

// dial connects to the server of cfg.URL (nats:// or tls://), upgrading to
// TLS when the URL or the server asks, sends CONNECT with cfg's
// credentials and waits for the server to take it. It fails with the
// server's -ERR, the TLS handshake's error or the network's.
func dial(ctx context.Context, cfg Config) (*conn, error) {
	u, err := url.Parse(cfg.URL)
	if err != nil {
		return nil, err
	}
	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", u.Host)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = nc.Close() })
	defer stop()
	c, r, err := handshake(nc, u, cfg)
	if err != nil {
		_ = nc.Close()
		return nil, cmp.Or(ctx.Err(), err)
	}
	go c.read(r)
	return c, nil
}

// handshake reads the server's INFO on nc, upgrades it to TLS when asked,
// and connects. It returns the
// connection and its reader.
func handshake(nc net.Conn, u *url.URL, cfg Config) (*conn, *bufio.Reader, error) {
	r := bufio.NewReader(nc)
	line, err := r.ReadString('\n')
	var in info
	op, args, _ := strings.Cut(strings.TrimSpace(line), " ")
	if op != "INFO" || json.Unmarshal([]byte(args), &in) != nil {
		return nil, nil, cmp.Or(err, fmt.Errorf("nats: the server opened with %q, not INFO", line))
	}
	if u.Scheme == "tls" || in.TLSRequired {
		config := &tls.Config{MinVersion: tls.VersionTLS12}
		if cfg.TLS != nil {
			config = cfg.TLS.Clone()
		}
		if config.ServerName == "" {
			config.ServerName = u.Hostname()
		}
		t := tls.Client(nc, config)
		if err := t.Handshake(); err != nil {
			return nil, nil, err
		}
		nc, r = t, bufio.NewReader(t)
	}
	connect, _ := json.Marshal(map[string]any{
		"verbose": false, "pedantic": false, "lang": "go", "name": "tacklr", "protocol": 1, "headers": true, "no_responders": true,
		"user": cfg.User, "pass": cfg.Password, "auth_token": cfg.Token, "tls_required": u.Scheme == "tls" || in.TLSRequired,
	})
	c := &conn{nc: nc, w: bufio.NewWriter(nc), inbox: "_INBOX." + rand.Text(), pending: map[string]chan msg{}, done: make(chan struct{})}
	fmt.Fprintf(c.w, "CONNECT %s\r\nPING\r\n", connect)
	_ = c.w.Flush()
	for {
		line, err := r.ReadString('\n')
		switch line = strings.TrimSpace(line); {
		case err != nil:
			return nil, nil, err
		case line == "PONG":
			return c, r, nil
		case strings.HasPrefix(line, "-ERR"):
			return nil, nil, fmt.Errorf("nats: %s", line)
		}
	}
}

// read reads the connection's messages until it fails, then ends the
// connection with why.
func (c *conn) read(r *bufio.Reader) { c.end(c.readAll(r)) }

// end ends the connection with err, unless it ended: every request that
// waits on it fails with err, and the next call dials again.
func (c *conn) end(err error) {
	c.mu.Lock()
	if !c.closed() {
		c.err = err
		close(c.done)
	}
	c.mu.Unlock()
	_ = c.nc.Close()
}

// readAll reads protocol lines and their payloads until one fails.
func (c *conn) readAll(r *bufio.Reader) error {
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return err
		}
		op, args, _ := strings.Cut(strings.TrimSpace(line), " ")
		switch op {
		case "MSG", "HMSG":
			m, err := readMsg(r, op == "HMSG", strings.Fields(args))
			if err != nil {
				return err
			}
			c.deliver(m)
		case "PING":
			c.write(context.Background(), "PONG\r\n")
		case "PONG":
			c.mu.Lock()
			if len(c.pongs) > 0 {
				close(c.pongs[0])
				c.pongs = c.pongs[1:]
			}
			c.mu.Unlock()
		case "-ERR":
			return fmt.Errorf("nats: %s", args)
		}
	}
}

// readMsg reads the payload of a MSG (subject, sid, optional reply, size)
// or an HMSG (with the header size before the total) from r.
func readMsg(r *bufio.Reader, headers bool, f []string) (msg, error) {
	sizes := 1
	if headers {
		sizes = 2
	}
	if len(f) < 2+sizes || len(f) > 3+sizes {
		return msg{}, fmt.Errorf("nats: a message line with %d fields", len(f))
	}
	m := msg{subject: f[0], sid: f[1]}
	if len(f) == 3+sizes {
		m.reply = f[2]
	}
	total, err := strconv.Atoi(f[len(f)-1])
	hsize := 0
	if headers && err == nil {
		hsize, err = strconv.Atoi(f[len(f)-2])
	}
	if err != nil || hsize > total {
		return msg{}, fmt.Errorf("nats: a message line with sizes %v", f[len(f)-sizes:])
	}
	buf := make([]byte, total+2)
	if _, err := io.ReadFull(r, buf); err != nil {
		return msg{}, err
	}
	m.data = buf[hsize:total]
	if headers {
		lines := strings.Split(string(buf[:hsize]), "\r\n")
		_, status, _ := strings.Cut(lines[0], " ")
		m.status, m.description, _ = strings.Cut(status, " ")
		m.header = map[string]string{}
		for _, line := range lines[1:] {
			if k, v, ok := strings.Cut(line, ":"); ok {
				m.header[k] = strings.TrimSpace(v)
			}
		}
	}
	return m, nil
}

// deliver sends m to the channel of its subscription, if one waits for
// it.
func (c *conn) deliver(m msg) {
	c.mu.Lock()
	ch := c.pending[m.sid]
	c.mu.Unlock()
	if ch != nil {
		ch <- m
	}
}

// request makes a new inbox for up to n messages: it returns the line
// that subscribes it, to write before the request, its subject, its
// channel, and how to end it, which unsubscribes it.
func (c *conn) request(n int) (sub, subject string, in chan msg, end func()) {
	sid := strconv.FormatUint(c.next.Add(1), 10)
	subject = c.inbox + "." + sid
	in = make(chan msg, n)
	c.mu.Lock()
	c.pending[sid] = in
	c.mu.Unlock()
	return "SUB " + subject + " " + sid + "\r\n", subject, in, func() {
		c.mu.Lock()
		delete(c.pending, sid)
		c.mu.Unlock()
		c.write(context.Background(), "UNSUB "+sid+"\r\n")
	}
}

// write writes protocol text and flushes it by ctx's deadline. A write
// that fails is not returned: the connection's reader fails as well, or
// the caller's wait for the answer ends with ctx and closes it.
func (c *conn) write(ctx context.Context, parts ...string) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	deadline, _ := ctx.Deadline()
	_ = c.nc.SetWriteDeadline(deadline)
	for _, p := range parts {
		_, _ = c.w.WriteString(p)
	}
	_ = c.w.Flush()
}

// flush waits until the server read everything written before it: its
// PONG to a PING. It fails with the connection's error, or ctx's.
func (c *conn) flush(ctx context.Context) error {
	pong := make(chan struct{})
	c.mu.Lock()
	c.pongs = append(c.pongs, pong)
	c.mu.Unlock()
	c.write(ctx, "PING\r\n")
	select {
	case <-pong:
		return nil
	case <-c.done:
		return c.failed()
	case <-ctx.Done():
		c.end(ctx.Err())
		return ctx.Err()
	}
}

// failed is why the connection ended.
func (c *conn) failed() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// closed reports whether the connection ended.
func (c *conn) closed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}
