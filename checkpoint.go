package tacklr

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/session"
)

// checkpointVersion is the schema of the checkpoint's rows. A checkpoint of
// another version fails to restore.
const checkpointVersion = 7

// The kinds of a checkpoint's rows. Host configuration (the search
// namespace and principals, AllowTools) is not in it: each step takes that
// from AgentOptions.
const (
	// rowVersion is the one row of the schema version.
	rowVersion = "version"
	// rowMessage is one message of the window, keyed by its position, so
	// an append writes only the new positions.
	rowMessage = "message"
	// rowCount is the one row of the provider's count of the last request
	// on the window.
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

// Checkpoint is the session's committed state as rows: the window of
// complete rounds, the plan, user state, permission decisions and search
// rests. A round in progress is not in it. Commit returns the rows it
// changed, so a runtime stores only those; only the harness reads their
// values.
func (a *Harness) Checkpoint() ([]session.CheckpointEntry, error) {
	rows := []session.CheckpointEntry{{Kind: rowVersion, Value: []byte(strconv.Itoa(checkpointVersion))}}
	add := func(kind, key string, v any) error {
		raw, err := json.Marshal(v)
		if err != nil {
			return fmt.Errorf("checkpoint %s %s: %w", kind, key, err)
		}
		rows = append(rows, session.CheckpointEntry{Kind: kind, Key: key, Value: raw})
		return nil
	}
	rows = append(rows, a.window.rows()...)
	todos, plan := a.session.Plan.snapshot()
	for i, td := range todos {
		_ = add(rowTodo, position(i), td) // strings only
	}
	if plan != "" {
		rows = append(rows, session.CheckpointEntry{Kind: rowPlan, Value: []byte(plan)})
	}
	for tool, d := range sortedMap(a.session.Permissions.snapshot()) {
		_ = add(rowPermission, tool, d) // an int
	}
	for name, r := range sortedMap(a.session.Search.Rests()) {
		_ = add(rowRest, name, r) // ids, scores and evidence
	}
	sm := a.session
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	for k, v := range sortedMap(sm.userState) {
		if err := add(rowState, k, v); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

// sortedMap yields m's entries in key order.
func sortedMap[V any](m map[string]V) func(func(string, V) bool) {
	return func(yield func(string, V) bool) {
		for _, k := range slices.Sorted(maps.Keys(m)) {
			if !yield(k, m[k]) {
				return
			}
		}
	}
}

// RestoreCheckpoint replaces the session's durable state with the rows'.
func (a *Harness) RestoreCheckpoint(rows []session.CheckpointEntry) error {
	rows = slices.Clone(rows)
	slices.SortFunc(rows, func(x, y session.CheckpointEntry) int {
		return cmp.Or(cmp.Compare(x.Kind, y.Kind), cmp.Compare(x.Key, y.Key))
	})
	var (
		version     int
		window      []session.CheckpointEntry
		todos       []Todo
		plan        string
		permissions = map[string]permissionDecision{}
		rests       = map[string]brain.Rest{}
		userState   = map[string]any{}
	)
	for _, r := range rows {
		var err error
		switch r.Kind {
		case rowVersion:
			version, err = strconv.Atoi(string(r.Value))
		case rowMessage, rowCount:
			window = append(window, r)
		case rowTodo:
			var td Todo
			err = json.Unmarshal(r.Value, &td)
			todos = append(todos, td)
		case rowPlan:
			plan = string(r.Value)
		case rowPermission:
			var d permissionDecision
			err = json.Unmarshal(r.Value, &d)
			permissions[r.Key] = d
		case rowRest:
			var rest brain.Rest
			err = json.Unmarshal(r.Value, &rest)
			rests[r.Key] = rest
		case rowState:
			var v any
			err = json.Unmarshal(r.Value, &v)
			userState[r.Key] = v
		default:
			err = fmt.Errorf("unknown row kind %q", r.Kind)
		}
		if err != nil {
			return fmt.Errorf("checkpoint %s %s: %w", r.Kind, r.Key, err)
		}
	}
	if version != checkpointVersion {
		return fmt.Errorf("checkpoint: unsupported version %d", version)
	}
	if err := a.window.restore(window); err != nil {
		return err
	}
	a.session.Plan.restore(todos, plan)
	a.session.Permissions.restore(permissions)
	a.session.Search.SetRests(rests)
	sm := a.session
	sm.mu.Lock()
	sm.userState = userState
	sm.mu.Unlock()
	a.committed = digestOf(rows)
	return nil
}

// digest is a hash of each row's value: what the harness keeps of the
// checkpoint it last committed or restored, so a commit can tell which rows
// changed without holding their bytes.
type digest map[session.CheckpointRow][sha256.Size]byte

func digestOf(rows []session.CheckpointEntry) digest {
	d := make(digest, len(rows))
	for _, r := range rows {
		d[session.CheckpointRow{Kind: r.Kind, Key: r.Key}] = sha256.Sum256(r.Value)
	}
	return d
}

// diff is the changes that take a checkpoint whose digest is prev to next:
// a put of each row that is new or changed, in next's order, then a delete
// of each row next does not have, in row order. It returns next's digest.
func diff(prev digest, next []session.CheckpointEntry) ([]session.CheckpointChange, digest) {
	d := digestOf(next)
	var changes []session.CheckpointChange
	for _, e := range next {
		row := session.CheckpointRow{Kind: e.Kind, Key: e.Key}
		if had, ok := prev[row]; !ok || had != d[row] {
			changes = append(changes, session.CheckpointChange{CheckpointEntry: e})
		}
	}
	gone := slices.SortedFunc(maps.Keys(prev), func(a, b session.CheckpointRow) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Key, b.Key))
	})
	for _, row := range gone {
		if _, kept := d[row]; !kept {
			changes = append(changes, session.CheckpointChange{CheckpointEntry: session.CheckpointEntry{Kind: row.Kind, Key: row.Key}, Delete: true})
		}
	}
	return changes, d
}
