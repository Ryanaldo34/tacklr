package session

// RejectionKind is why the engine's host API refused a command or a read.
type RejectionKind string

const (
	// RejectNotFound is a session, agent, specialist or record that is
	// not there.
	RejectNotFound RejectionKind = "not_found"
	// RejectUnavailable is a request the engine cannot take now: no agent
	// host is registered, its authorize hook failed, a backend failed, or
	// another engine process owns the session (Rejection.Owner).
	RejectUnavailable RejectionKind = "unavailable"
	// RejectUnauthorized is a caller the agent host's authorize hook
	// denied, or one the engine cannot identify.
	RejectUnauthorized RejectionKind = "unauthorized"
	// RejectInvalid is a request the engine cannot run as it is.
	RejectInvalid RejectionKind = "invalid"
)

// Rejection is a command or a read the engine's host API refused: its
// kind and why, and, for a session another engine process owns, that
// process's address, which the caller sends it to instead.
type Rejection struct {
	Kind  RejectionKind `json:"kind"`
	Text  string        `json:"text"`
	Owner string        `json:"owner,omitempty"`
}

func (r *Rejection) Error() string { return string(r.Kind) + ": " + r.Text }

// EventPage is a page of a session's logged events: those of its log's
// entries through Through, and whether entries follow.
type EventPage struct {
	Events  []Event `json:"events"`
	Through Seq     `json:"through"`
	More    bool    `json:"more"`
}
