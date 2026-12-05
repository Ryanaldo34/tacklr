package session

// Row is one row of a session's State: one message of the window, the
// count, one todo, the plan, one user-state key, one permission decision
// or one search rest. Kind names what it is and Key which one; only the
// harness reads Value.
type Row struct {
	Kind  string `json:"kind"`
	Key   string `json:"key,omitempty"`
	Value []byte `json:"value"`
}

// RowChange is one change a step makes to its session's State: a put of
// the row, or with Delete the removal of the row its Kind and Key name.
type RowChange struct {
	Row
	Delete bool `json:"delete,omitempty"`
}
