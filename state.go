package tacklr

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// State is a session's committed state: its context window and what its
// calls committed: user state (each value as JSON), the plan (its todos and
// document), the user's permission answers by tool and each search tool's
// ranked rest. It is plain data and a value: a change returns a new State
// and changes none, so a step reads one without a lock. The engine holds
// one per session: Commit and Infer return the next, RunCall reads it, and
// Rows gives the rows a step changed.
type State struct {
	Window   []*message.Message
	Values   map[string]json.RawMessage
	Todos    []Todo
	Document string
	// Count is the provider's count of the last request on Window. It
	// survives an append, because that request is a prefix of the next
	// one; a window that is replaced forgets it.
	Count       TokenCount
	Permissions map[string]session.PermissionOption
	Rests       map[string]brain.Rest
}

// Keep is a write to the agent's brain that a step asks for and the engine
// makes once the step is logged: the messages that left the window (a
// collapse or a handoff), kept as the session's messages for search. Its
// ID is the brain record's, so making it twice writes the same record.
type Keep struct {
	ID uuid.UUID `json:"id"`
	// Scope is the session's brain scope.
	Scope    brain.Scope            `json:"scope"`
	Session  string                 `json:"session"`
	Messages []brain.SessionMessage `json:"messages"`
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
	// rowPermission is one tool's remembered always-answer.
	rowPermission = "permission"
	// rowRest is one search rest (search, related).
	rowRest = "rest"
)

// position is the key of the n-th row of an ordered kind: fixed-width, so
// keys sort in order.
func position(n int) string { return fmt.Sprintf("%08d", n) }

// LoadState is the State whose rows are rows, in kind and key order, as
// ledger.Store.State gives them. It fails on a row it cannot decode, of a
// kind it does not know, and on a message a model cannot read: one of no
// known role, a tool message without the call it answers, or another
// with one. A tool call whose result the window lacks is valid: a round's
// calls get their results, or a cancelled one, when it commits.
func LoadState(rows []session.Row) (State, error) {
	s := State{Values: map[string]json.RawMessage{}, Permissions: map[string]session.PermissionOption{}, Rests: map[string]brain.Rest{}}
	for _, r := range rows {
		var err error
		switch r.Kind {
		case rowMessage:
			m := new(message.Message)
			err = json.Unmarshal(r.Value, m)
			switch tool := m.Role == message.RoleTool; {
			case err != nil:
			case !tool && !slices.Contains([]message.Role{message.RoleUser, message.RoleAssistant, message.RoleReasoning, message.RoleSystem, message.RoleDeveloper}, m.Role):
				err = fmt.Errorf("unsupported role %q", m.Role)
			case tool != (m.ToolCallID != ""):
				err = fmt.Errorf("a %s message with tool_call_id %q: a tool message has one, no other", m.Role, m.ToolCallID)
			}
			s.Window = append(s.Window, m)
		case rowCount:
			err = json.Unmarshal(r.Value, &s.Count)
		case rowTodo:
			var td Todo
			err = json.Unmarshal(r.Value, &td)
			s.Todos = append(s.Todos, td)
		case rowPlan:
			s.Document = string(r.Value)
		case rowPermission:
			var opt session.PermissionOption
			err = json.Unmarshal(r.Value, &opt)
			s.Permissions[r.Key] = opt
		case rowRest:
			var rest brain.Rest
			err = json.Unmarshal(r.Value, &rest)
			s.Rests[r.Key] = rest
		case rowState:
			s.Values[r.Key] = r.Value
		default:
			err = fmt.Errorf("unknown row kind %q", r.Kind)
		}
		if err != nil {
			return State{}, fmt.Errorf("state row %s %s: %w", r.Kind, r.Key, err)
		}
	}
	return s, nil
}

// Rows are the row changes that take prev to next, in kind and key order:
// the window's messages after the ones next shares with prev from the
// start (the same *message.Message: a step that keeps a message keeps
// its pointer, and a message is never changed in place), its count, the todos that changed or left, the plan document, and
// the user-state, permission and rest keys that changed or left.
func Rows(prev, next State) []session.RowChange {
	var out []session.RowChange
	put := func(kind, key string, value []byte) {
		out = append(out, session.RowChange{Row: session.Row{Kind: kind, Key: key, Value: value}})
	}
	del := func(kind, key string) {
		out = append(out, session.RowChange{Row: session.Row{Kind: kind, Key: key}, Delete: true})
	}
	shared := 0
	for shared < min(len(next.Window), len(prev.Window)) && next.Window[shared] == prev.Window[shared] {
		shared++
	}
	for i := shared; i < len(next.Window); i++ {
		put(rowMessage, position(i), encode(next.Window[i]))
	}
	for i := len(next.Window); i < len(prev.Window); i++ {
		del(rowMessage, position(i))
	}
	switch {
	case next.Count == prev.Count:
	case next.Count.Tokens > 0:
		put(rowCount, "", encode(next.Count))
	default:
		del(rowCount, "")
	}
	for i, td := range next.Todos {
		if i >= len(prev.Todos) || td != prev.Todos[i] {
			put(rowTodo, position(i), encode(td))
		}
	}
	for i := len(next.Todos); i < len(prev.Todos); i++ {
		del(rowTodo, position(i))
	}
	switch {
	case next.Document == prev.Document:
	case next.Document != "":
		put(rowPlan, "", []byte(next.Document))
	default:
		del(rowPlan, "")
	}
	diffRows(rowState, prev.Values, next.Values, func(v json.RawMessage) []byte { return v }, put, del)
	diffRows(rowPermission, prev.Permissions, next.Permissions, encode, put, del)
	diffRows(rowRest, prev.Rests, next.Rests, encode, put, del)
	slices.SortFunc(out, func(a, b session.RowChange) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Key, b.Key))
	})
	return out
}

// diffRows puts each key of next whose row (its value as row gives it)
// is not prev's as a row of kind, and deletes each key of prev that next
// has not.
func diffRows[V any](kind string, prev, next map[string]V, row func(V) []byte, put func(kind, key string, value []byte), del func(kind, key string)) {
	for key, v := range next {
		value := row(v)
		if old, ok := prev[key]; !ok || !bytes.Equal(row(old), value) {
			put(kind, key, value)
		}
	}
	for key := range prev {
		if _, ok := next[key]; !ok {
			del(kind, key)
		}
	}
}

// encode is v as a row's value. Every row holds plain data.
func encode[V any](v V) []byte {
	raw, _ := json.Marshal(v)
	return raw
}

// Fork is the State a forked specialist starts from: s's context window
// and user state values, without the plan, the user's permission answers,
// the search rests and the window's count, which are the session's own.
func (s State) Fork() State {
	return State{Window: s.Window, Values: s.Values}
}

// withWindow is s with the window msgs and its count.
func (s State) withWindow(msgs []*message.Message, count TokenCount) State {
	s.Window, s.Count = msgs, count
	return s
}

// apply is s with w's writes, in order. Commit applies each call's writes to the session's State, and a call
// sees the session's with its own writes on top: one rule for both.
func (s State) apply(w callWrites) State {
	s.Values, s.Permissions, s.Rests = cloneMap(s.Values), cloneMap(s.Permissions), cloneMap(s.Rests)
	for _, sw := range w.State {
		if sw.Deleted {
			delete(s.Values, sw.Key)
		} else {
			s.Values[sw.Key] = sw.Value
		}
	}
	for _, pw := range w.Permissions {
		s.Permissions[pw.Tool] = pw.Option
	}
	for _, rw := range w.Rests {
		s.Rests[rw.Key] = rw.Rest
	}
	if w.Plan != nil {
		s.Todos, s.Document = w.Plan.Todos, w.Plan.Document
	}
	return s
}

// cloneMap is a copy of m to write to; a nil m is an empty map.
func cloneMap[M ~map[K]V, K comparable, V any](m M) M {
	if m == nil {
		return M{}
	}
	return maps.Clone(m)
}
