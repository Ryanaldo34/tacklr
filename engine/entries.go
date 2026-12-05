package engine

import (
	"encoding/json"
	"fmt"

	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/session"
)

// The kinds of a session's log entries.
const (
	// kindWake is a wake that reached the session: a prompt, a resume, a
	// cancel, a close or a job's end.
	kindWake ledger.Kind = "wake"
	// kindEvent is a durable event of the session, for its subscribers.
	kindEvent ledger.Kind = "event"
	// kindStep is a step the session ran and its result; it puts the
	// session's state after the step (rowEngine).
	kindStep ledger.Kind = "step"
	// kindCall is one call of a Tools step that ran; it puts the call's
	// outcome (rowCall).
	kindCall ledger.Kind = "call"
)

// The kinds of the State rows the engine owns, beside the harness's.
const (
	// rowEngine is the one row of the session's state (sessionState).
	rowEngine = "engine"
	// rowCall is one call of the Tools step the session waits on that ran
	// (a tacklr.Call), keyed by its index; the step's own entry deletes
	// them.
	rowCall = "call"
)

// record is the value of a step's entry: its kind, its result and the
// error it ended with.
type record struct {
	Step  requestKind     `json:"step,omitempty"`
	Value json.RawMessage `json:"value,omitempty"`
	Err   *stepError      `json:"err,omitempty"`
}

// queued is a wake in the mailbox: the Seq of its entry, and the wake.
type queued struct {
	Seq  session.Seq
	Wake Wake
}

// stepError is a step's error as the log keeps it: its text, and the kind
// of failure a client acts on.
type stepError struct {
	Text string           `json:"text"`
	Kind session.FailKind `json:"kind,omitempty"`
}

func encodeErr(err error) *stepError {
	if err == nil {
		return nil
	}
	return &stepError{Text: err.Error(), Kind: session.KindOf(err)}
}

// encode is v as an entry's or a row's value. Every type the engine logs
// is plain data (host state is checked by checkState before it enters a
// session), so a value JSON cannot hold is a bug in the engine: it panics
// rather than log what it could not keep.
func encode(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("engine: a %T cannot be logged: %v", v, err))
	}
	return raw
}
