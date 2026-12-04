package session

// CheckpointEntry is one row of a session's checkpoint: one message of the
// window, one todo, the plan, one user-state key, one permission decision
// or one search rest. Kind names what it is and Key which one; only the
// harness reads Value. A commit writes only the rows it changed.
type CheckpointEntry struct {
	Kind  string `json:"kind"`
	Key   string `json:"key,omitempty"`
	Value []byte `json:"value"`
}

// CheckpointChange is one change a commit makes: a put of the entry, or
// with Delete the removal of the row its Kind and Key name.
type CheckpointChange struct {
	CheckpointEntry
	Delete bool `json:"delete,omitempty"`
}

// CheckpointRow names one row of a checkpoint.
type CheckpointRow struct {
	Kind, Key string
}
