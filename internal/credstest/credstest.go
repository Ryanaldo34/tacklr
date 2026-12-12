// Package credstest is an in-memory source of users' credentials for
// tests: the agent host's (credential.Credentials) and the sandbox
// client's (sandbox.Credentials) alike.
package credstest

import (
	"context"
	"slices"
	"sync"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// Call is one call a Store took: its op (get or refresh), the session it
// named and the credential's name.
type Call struct {
	Op, Session, Name string
}

// Store keeps one credential per name for every session, and the
// credentials the next refreshes of a name give, in order. A refresh of a
// token the Store replaced already gives the one it holds. A name with no
// credential, or none left to refresh to, is fault.ErrAuthExpired.
type Store struct {
	mu      sync.Mutex
	creds   map[string]agenthost.Credential
	next    map[string][]agenthost.Credential
	calls   []Call
	err     error
	release chan struct{}
}

// New is a Store with creds.
func New(creds ...agenthost.Credential) *Store {
	s := &Store{creds: map[string]agenthost.Credential{}, next: map[string][]agenthost.Credential{}}
	for _, c := range creds {
		s.creds[c.Name] = c
	}
	return s
}

// Renews makes c what the next refresh of its name gives, after the ones
// it gives already.
func (s *Store) Renews(c agenthost.Credential) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next[c.Name] = append(s.next[c.Name], c)
}

// Fail makes every later call fail with err, the host's source being
// down. Nil makes them answer again.
func (s *Store) Fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

// Hold makes every later call wait until release, or until its ctx ends.
func (s *Store) Hold() (release func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.release = make(chan struct{})
	return sync.OnceFunc(func() { close(s.release) })
}

// wait waits for a Hold's release, and returns the error of Fail, or
// ctx's when it ends first.
func (s *Store) wait(ctx context.Context) error {
	s.mu.Lock()
	release := s.release
	s.mu.Unlock()
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Calls are the calls the Store took, in order.
func (s *Store) Calls() []Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

// Get is the credential name, for any session.
func (s *Store) Get(ctx context.Context, session, name string) (agenthost.Credential, error) {
	if err := s.wait(ctx); err != nil {
		return agenthost.Credential{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, Call{Op: "get", Session: session, Name: name})
	c, ok := s.creds[name]
	if !ok {
		return agenthost.Credential{}, fault.ErrAuthExpired
	}
	return c, nil
}

// Refresh is the next credential of stale's name.
func (s *Store) Refresh(ctx context.Context, session string, stale agenthost.Credential) (agenthost.Credential, error) {
	if err := s.wait(ctx); err != nil {
		return agenthost.Credential{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, Call{Op: "refresh", Session: session, Name: stale.Name})
	if c, ok := s.creds[stale.Name]; ok && stale.Token != "" && c.Token != stale.Token {
		return c, nil
	}
	next := s.next[stale.Name]
	if len(next) == 0 {
		return agenthost.Credential{}, fault.ErrAuthExpired
	}
	s.next[stale.Name] = next[1:]
	s.creds[stale.Name] = next[0]
	return next[0], nil
}
