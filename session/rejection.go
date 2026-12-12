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
	// RejectConflict is a prompt whose Number is past the session's next:
	// Rejection.Prompts is how many it took, the caller sends again from
	// the one after.
	RejectConflict RejectionKind = "conflict"
)

// Rejection is a command or a read the engine's host API refused: its
// kind and why, and, for a session another engine process owns, that
// process's address, which the caller sends it to instead.
type Rejection struct {
	Kind    RejectionKind `json:"kind"`
	Text    string        `json:"text"`
	Owner   string        `json:"owner,omitempty"`
	Prompts int           `json:"prompts,omitempty"`
}

// Error is the rejection's kind and why.
func (r *Rejection) Error() string { return string(r.Kind) + ": " + r.Text }

// EventPage is a page of a session's logged events: those of its log's
// entries through Through, and whether entries follow.
type EventPage struct {
	Events  []Event `json:"events"`
	Through Seq     `json:"through"`
	More    bool    `json:"more"`
}

// Published is one message of the engine's event bus: a logged event of
// session Session, of the tree of Root, at Seq of its log; or the
// Rejection of the queue command Command for session Session. Delivery is
// at least once: a consumer dedupes events by Session and Seq, and
// rejections by Command.
type Published struct {
	Session ID     `json:"session"`
	Root    ID     `json:"root"`
	Seq     Seq    `json:"seq,omitempty"`
	Event   *Event `json:"event,omitempty"`
	// Omitted says the event was too large for the bus: read it from the
	// host API's events after Seq-1.
	Omitted   bool       `json:"omitted,omitempty"`
	Command   string     `json:"command,omitempty"`
	Rejection *Rejection `json:"rejection,omitempty"`
}
