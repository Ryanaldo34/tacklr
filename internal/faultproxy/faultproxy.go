// Package faultproxy is an HTTP proxy that live tests put in front of a
// backend (a container such as Helix, an S3 server or Azurite) to fail its
// traffic at the network. With no rule set, the proxy forwards every request.
// A rule makes it reset the connection, or answer with a status and body of
// its own, for every request or for the requests that match. Rules are ordered: a request takes the first
// rule that matches it, so a test scripts a sequence of answers with Once
// rules.
package faultproxy

import (
	"bytes"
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
	srv    *httptest.Server
	target *url.URL
	mu     sync.Mutex
	rules  []Rule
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

// Reset closes the connection with a TCP reset before it answers. The client
// reads "connection reset by peer".
func Reset() Fault { return Fault{reset: true} }

// Start starts a proxy in front of target, the backend's base URL. The proxy
// stops when t ends.
func Start(t testing.TB, target *url.URL) *Proxy {
	t.Helper()
	p := &Proxy{target: target}
	p.srv = httptest.NewServer(p)
	t.Cleanup(p.srv.Close)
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

// ServeHTTP applies the first rule that matches r, or forwards it.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f, ok := p.claim(r, body)
	switch {
	case !ok:
		p.forward(w, r)
	case f.reset:
		conn, _, _ := http.NewResponseController(w).Hijack()
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.SetLinger(0)
		}
		_ = conn.Close()
	default:
		w.WriteHeader(f.status)
		_, _ = io.WriteString(w, f.body)
	}
}

// claim returns the fault of the first rule that matches r, and removes a
// Once rule so that no other request gets it. Each Match reads the body
// afresh, and r keeps it for the backend.
func (p *Proxy) claim(r *http.Request, body []byte) (Fault, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	defer func() { r.Body = io.NopCloser(bytes.NewReader(body)) }()
	for i, rule := range p.rules {
		r.Body = io.NopCloser(bytes.NewReader(body))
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

// forward sends r to the backend.
func (p *Proxy) forward(w http.ResponseWriter, r *http.Request) {
	rp := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(p.target)
			pr.Out.Host = pr.In.Host
		},
		FlushInterval: -1,
		ErrorLog:      log.New(io.Discard, "", 0),
	}
	rp.ServeHTTP(w, r)
}
