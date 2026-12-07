// Package faultproxy is an HTTP proxy that live tests put in front of a
// backend (a container such as Helix, an S3 server or Azurite, or an mTLS
// HTTP/2 server) to fail its traffic at the network. With no rule set, the
// proxy forwards every request, streaming its body both ways.
// A rule makes it reset the connection, or answer with a status and body of
// its own, for every request or for the requests that match. Rules are ordered: a request takes the first
// rule that matches it, so a test scripts a sequence of answers with Once
// rules.
package faultproxy

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync"
	"testing"
)

// Proxy forwards to one backend and applies the rules that are set.
type Proxy struct {
	srv       *httptest.Server
	target    *url.URL
	transport http.RoundTripper
	mu        sync.Mutex
	rules     []Rule
	// live cuts each request the proxy is forwarding: it cancels the
	// request to the backend and closes the client's body, which the
	// request to the backend may be blocked reading.
	live map[*http.Request]func()
}

// Rule chooses the requests that get a fault.
type Rule struct {
	// Match chooses the requests. Nil matches every request. Match can read
	// the request body: the proxy gives the body again to the backend.
	Match func(*http.Request) bool
	Fault Fault
	// Once applies the fault to one request only, then removes the rule.
	Once bool
}

// Fault is what the proxy does with a matched request: answer with a status
// and body, or reset the connection.
type Fault struct {
	reset  bool
	status int
	body   string
}

// Answer answers with status and body, and does not forward the request.
func Answer(status int, body string) Fault { return Fault{status: status, body: body} }

// Reset closes the connection with a TCP reset before it answers: the
// client reads "connection reset by peer". Over HTTP/2 it resets the
// request's stream.
func Reset() Fault { return Fault{reset: true} }

// Start starts a proxy in front of target, the backend's base URL. The proxy
// stops when t ends.
func Start(t testing.TB, target *url.URL) *Proxy {
	t.Helper()
	p := &Proxy{target: target, transport: http.DefaultTransport, live: map[*http.Request]func(){}}
	p.srv = httptest.NewServer(p)
	t.Cleanup(p.srv.Close)
	return p
}

// StartTLS starts an HTTP/2 proxy in front of target that serves TLS with
// server and dials target over HTTP/2 with client, so a test can fail an
// mTLS link. The proxy stops when t ends, closing every connection.
func StartTLS(t testing.TB, target *url.URL, server, client *tls.Config) *Proxy {
	t.Helper()
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	p := &Proxy{target: target, transport: &http.Transport{TLSClientConfig: client, Protocols: protocols}, live: map[*http.Request]func(){}}
	p.srv = httptest.NewUnstartedServer(p)
	p.srv.EnableHTTP2 = true
	p.srv.TLS = server
	p.srv.StartTLS()
	t.Cleanup(func() {
		p.srv.CloseClientConnections()
		p.srv.Close()
	})
	return p
}

// URL is the base URL a client uses in place of the backend's.
func (p *Proxy) URL() string { return p.srv.URL }

// Set replaces the rules with rules, in order.
func (p *Proxy) Set(rules ...Rule) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rules = rules
}

// Cut ends every request being forwarded that match chooses, at once: the
// backend and the client each see their stream reset, as when a connection
// is lost.
func (p *Proxy) Cut(match func(*http.Request) bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for r, cut := range p.live {
		if match(r) {
			cut()
		}
	}
}

// ServeHTTP applies the first rule that matches r, or forwards it.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body := &replay{src: r.Body, closer: r.Body}
	f, ok := p.claim(r, body)
	r.Body = body.rest()
	switch {
	case !ok:
		p.forward(w, r)
	case f.reset:
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.SetLinger(0)
		}
		_ = conn.Close()
	default:
		w.WriteHeader(f.status)
		_, _ = io.WriteString(w, f.body)
	}
}

// replay is a request body that each Match reads afresh from its start:
// read keeps what the matches read so far of src, and the backend gets it
// again before the rest, so a stream's body is read only as far as a match
// reads it.
type replay struct {
	read   bytes.Buffer
	src    io.Reader
	closer io.Closer
}

// again is the body from its start for one Match.
func (b *replay) again() io.ReadCloser {
	return struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(b.read.Bytes()), io.TeeReader(b.src, &b.read)), b.closer}
}

// rest is the body from its start for the backend.
func (b *replay) rest() io.ReadCloser {
	return struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(b.read.Bytes()), b.src), b.closer}
}

// claim returns the fault of the first rule that matches r, and removes a
// Once rule so that no other request gets it. Each Match reads the body
// afresh.
func (p *Proxy) claim(r *http.Request, body *replay) (Fault, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, rule := range p.rules {
		r.Body = body.again()
		if rule.Match != nil && !rule.Match(r) {
			continue
		}
		if rule.Once {
			p.rules = append(p.rules[:i:i], p.rules[i+1:]...)
		}
		return rule.Fault, true
	}
	return Fault{}, false
}

// forward sends r to the backend, until Cut cuts it.
func (p *Proxy) forward(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithCancel(r.Context())
	p.mu.Lock()
	p.live[r] = func() {
		cancel()
		_ = r.Body.Close()
	}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.live, r)
		p.mu.Unlock()
		cancel()
	}()
	rp := &httputil.ReverseProxy{
		Transport: p.transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(p.target)
			pr.Out.Host = pr.In.Host
		},
		FlushInterval: -1,
		ErrorLog:      log.New(io.Discard, "", 0),
	}
	rp.ServeHTTP(w, r.WithContext(ctx))
}
