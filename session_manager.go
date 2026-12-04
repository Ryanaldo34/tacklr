package tacklr

import (
	"encoding/json"
	"log/slog"
	"maps"
	"slices"
	"sync"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// permissionDecision is a tool's remembered allow-always or deny-always.
type permissionDecision int

const (
	permNone permissionDecision = iota
	permAllowAlways
	permDenyAlways
)

// committed is a session's committed state: its user state, the user's
// permission answers, each search tool's ranked rest, and its plan (the
// todos and the document). It is a value: apply returns a new one and
// changes none, so a reader keeps one without a lock. Commit applies each
// call's writes to the session's, and a call sees the session's with its
// own writes on top: one rule for both.
type committed struct {
	State       map[string]any
	Permissions map[string]permissionDecision
	Rests       map[string]brain.Rest
	Todos       []Todo
	Document    string
}

func newCommitted() committed {
	return committed{State: map[string]any{}, Permissions: map[string]permissionDecision{}, Rests: map[string]brain.Rest{}}
}

// apply is c with w's writes, in order. A plan change that no longer
// applies (another call of the round changed the plan first) is skipped.
func (c committed) apply(w callWrites) committed {
	c.State, c.Permissions, c.Rests = maps.Clone(c.State), maps.Clone(c.Permissions), maps.Clone(c.Rests)
	for _, sw := range w.State {
		if sw.Deleted {
			delete(c.State, sw.Key)
			continue
		}
		var v any
		_ = json.Unmarshal(sw.Value, &v)
		c.State[sw.Key] = v
	}
	for _, pw := range w.Permissions {
		c.Permissions[pw.Tool] = pw.Decision
	}
	for _, rw := range w.Rests {
		c.Rests[rw.Key] = rw.Rest
	}
	for _, op := range w.Plan {
		todos, doc, _, err := op.change()(slices.Clone(c.Todos), c.Document)
		if err != nil {
			slog.Warn("plan change skipped", "area", telemetry.AreaHarness, "error", err)
			continue
		}
		c.Todos, c.Document = todos, doc
	}
	return c
}

// sessionManager is one session's committed state, the host's grants
// (AllowTools, configuration that is never committed), and whether the
// todos changed since the harness last streamed them.
type sessionManager struct {
	mu           sync.Mutex
	c            committed
	granted      map[string]bool
	todosUpdated bool
}

func newSessionManager() *sessionManager {
	return &sessionManager{c: newCommitted()}
}

// get is the session's committed state.
func (s *sessionManager) get() committed {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.c
}

// set replaces the committed state, from a checkpoint.
func (s *sessionManager) set(c committed) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.c, s.todosUpdated = c, false
}

// setState upserts host values (CreateSession, Prompt, or Resume State).
func (s *sessionManager) setState(state map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.c.State = maps.Clone(s.c.State)
	maps.Copy(s.c.State, state)
}

// apply applies one call's writes to the committed state.
func (s *sessionManager) apply(w callWrites) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.c = s.c.apply(w)
	s.todosUpdated = s.todosUpdated || len(w.Plan) > 0
}

// takeTodosUpdated is the todos when a plan change was committed since
// the last take.
func (s *sessionManager) takeTodosUpdated() ([]Todo, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	updated := s.todosUpdated
	s.todosUpdated = false
	return slices.Clone(s.c.Todos), updated
}

// decision is the permission answer for the tool qualified-named name in
// c: the user's decision, else the host's grant.
func (s *sessionManager) decision(c committed, name string) permissionDecision {
	if d := c.Permissions[name]; d != permNone {
		return d
	}
	if s.granted[name] {
		return permAllowAlways
	}
	return permNone
}
