package tacklr

import (
	"cmp"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// permissionDecision is a tool's remembered allow-always or deny-always.
type permissionDecision int

const (
	permNone permissionDecision = iota
	permAllowAlways
	permDenyAlways
)

// State is a session's committed state: its context window and what its
// calls committed: user state (each value as JSON), the plan (its todos and
// document), the user's permission answers and each search tool's ranked
// rest. It is a value: a change returns a new State and changes none, so a
// step reads one without a lock. The engine holds one per session: Commit
// and Infer return the next, RunCall reads it, and Changes gives what the
// ledger stores of it.
type State struct {
	Window   []*message.Message
	Values   map[string]json.RawMessage
	Todos    []Todo
	Document string

	// count is the provider's count of the last request on Window. It
	// survives an append, because that request is a prefix of the next
	// one; a window that is replaced forgets it.
	count       requestCount
	permissions map[string]permissionDecision
	rests       map[string]brain.Rest
	// changes are the rows changed since LoadState or the last Changes, in
	// the order they changed.
	changes []ledger.RowChange
}

// The kinds of a State's rows.
const (
	// rowMessage is one message of the window, keyed by its position, so
	// an append writes only the new positions.
	rowMessage = "message"
	// rowCount is the one row of the window's count.
	rowCount = "count"
	// rowTodo is one todo of the plan, keyed by its position.
	rowTodo = "todo"
	// rowPlan is the one row of the plan document.
	rowPlan = "plan"
	// rowState is one user-state key.
	rowState = "state"
	// rowPermission is one tool's permission decision.
	rowPermission = "permission"
	// rowRest is one search rest (search, related).
	rowRest = "rest"
)

// position is the key of the n-th row of an ordered kind: fixed-width, so
// keys sort in order.
func position(n int) string { return fmt.Sprintf("%08d", n) }

// LoadState is the State whose rows are rows, in kind and key order, as
// ledger.Store.State gives them.
func LoadState(rows []ledger.Row) (State, error) {
	s := State{Values: map[string]json.RawMessage{}, permissions: map[string]permissionDecision{}, rests: map[string]brain.Rest{}}
	for _, r := range rows {
		var err error
		switch r.Kind {
		case rowMessage:
			m := new(message.Message)
			err = json.Unmarshal(r.Value, m)
			s.Window = append(s.Window, m)
		case rowCount:
			err = json.Unmarshal(r.Value, &s.count)
		case rowTodo:
			var td Todo
			err = json.Unmarshal(r.Value, &td)
			s.Todos = append(s.Todos, td)
		case rowPlan:
			s.Document = string(r.Value)
		case rowPermission:
			var d permissionDecision
			err = json.Unmarshal(r.Value, &d)
			s.permissions[r.Key] = d
		case rowRest:
			var rest brain.Rest
			err = json.Unmarshal(r.Value, &rest)
			s.rests[r.Key] = rest
		case rowState:
			s.Values[r.Key] = r.Value
		default:
			err = fmt.Errorf("unknown row kind %q", r.Kind)
		}
		if err != nil {
			return State{}, fmt.Errorf("state row %s %s: %w", r.Kind, r.Key, err)
		}
	}
	if err := ValidateMessages(s.Window); err != nil {
		return State{}, fmt.Errorf("state: invalid context window: %w", err)
	}
	return s, nil
}

// Changes are the rows of s changed since LoadState or the last Changes,
// one change per row (its last) in kind and key order, and s without them.
func (s State) Changes() ([]ledger.RowChange, State) {
	last := map[[2]string]ledger.RowChange{}
	for _, c := range s.changes {
		last[[2]string{c.Kind, c.Key}] = c
	}
	s.changes = nil
	return slices.SortedFunc(maps.Values(last), func(a, b ledger.RowChange) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Key, b.Key))
	}), s
}

// put notes a put of the row kind and key with value.
func (s *State) put(kind, key string, value []byte) {
	s.changes = append(slices.Clip(s.changes), ledger.RowChange{Row: ledger.Row{Kind: kind, Key: key, Value: value}})
}

// del notes a delete of the row kind and key.
func (s *State) del(kind, key string) {
	s.changes = append(slices.Clip(s.changes), ledger.RowChange{Row: ledger.Row{Kind: kind, Key: key}, Delete: true})
}

// encode is v as a row's value. Every row holds plain data.
func encode(v any) []byte {
	raw, _ := json.Marshal(v)
	return raw
}

// withWindow is s with the window msgs and its count. The messages s's
// window shares with msgs from the start keep their rows.
func (s State) withWindow(msgs []*message.Message, count requestCount) State {
	keep := 0
	for keep < min(len(msgs), len(s.Window)) && msgs[keep] == s.Window[keep] {
		keep++
	}
	for i := keep; i < len(msgs); i++ {
		s.put(rowMessage, position(i), encode(msgs[i]))
	}
	for i := len(msgs); i < len(s.Window); i++ {
		s.del(rowMessage, position(i))
	}
	switch {
	case count == s.count:
	case count.Tokens > 0:
		s.put(rowCount, "", encode(count))
	default:
		s.del(rowCount, "")
	}
	s.Window, s.count = msgs, count
	return s
}

// apply is s with w's writes, in order. A plan change that no longer
// applies (another call of the round changed the plan first) is skipped.
// Commit applies each call's writes to the session's State, and a call
// sees the session's with its own writes on top: one rule for both.
func (s State) apply(w callWrites) State {
	s.Values, s.permissions, s.rests = cloneMap(s.Values), cloneMap(s.permissions), cloneMap(s.rests)
	for _, sw := range w.State {
		if sw.Deleted {
			delete(s.Values, sw.Key)
			s.del(rowState, sw.Key)
			continue
		}
		s.Values[sw.Key] = sw.Value
		s.put(rowState, sw.Key, sw.Value)
	}
	for _, pw := range w.Permissions {
		s.permissions[pw.Tool] = pw.Decision
		s.put(rowPermission, pw.Tool, encode(pw.Decision))
	}
	for _, rw := range w.Rests {
		s.rests[rw.Key] = rw.Rest
		s.put(rowRest, rw.Key, encode(rw.Rest))
	}
	if len(w.Plan) == 0 {
		return s
	}
	todos, doc := s.Todos, s.Document
	for _, op := range w.Plan {
		next, nextDoc, _, err := op.change()(slices.Clone(todos), doc)
		if err != nil {
			slog.Warn("plan change skipped", "area", telemetry.AreaHarness, "error", err)
			continue
		}
		todos, doc = next, nextDoc
	}
	for i, td := range todos {
		s.put(rowTodo, position(i), encode(td))
	}
	for i := len(todos); i < len(s.Todos); i++ {
		s.del(rowTodo, position(i))
	}
	if doc != "" {
		s.put(rowPlan, "", []byte(doc))
	}
	s.Todos, s.Document = todos, doc
	return s
}

// cloneMap is a copy of m to write to; a nil m is an empty map.
func cloneMap[M ~map[K]V, K comparable, V any](m M) M {
	if m == nil {
		return M{}
	}
	return maps.Clone(m)
}
