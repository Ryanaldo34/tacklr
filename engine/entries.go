package engine

import (
	"encoding/json"
	"fmt"

	"github.com/ryanaldo34/tacklr"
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
	// kindStep is a step the session ran: it puts the session's state
	// after the step (rowEngine) and the State rows the step changed.
	kindStep ledger.Kind = "step"
	// kindCall is one call of a Tools step that ran: it puts the call's
	// input and outcome (rowCall) until the step's own entry.
	kindCall ledger.Kind = "call"
	// kindEffect is one side effect of a call or of a job it queued that
	// ended, or one of its failed attempts (tacklr.SideEffect), or a job's
	// end: it puts the record (rowEffect).
	kindEffect ledger.Kind = "effect"
)

// The kinds of the State rows the engine owns, beside the harness's.
const (
	// rowEngine is the one row of the session's state (sessionState).
	rowEngine = "engine"
	// rowCall is one call of the Tools step the session waits on that ran
	// (a ran), keyed by its index; the step's own entry deletes them.
	rowCall = "call"
	// rowEffect is the record of one side effect of a call of the open
	// round or with a running job (a callEffect), keyed by the call's id,
	// the job's key and the side effect's key; a step's entry deletes
	// those of the calls that are neither.
	rowEffect = "effect"
)

// effectScope is whose side effects records are: a call's, or with Job
// the job of the call by that key.
type effectScope struct {
	Call string `json:"call"`
	Job  string `json:"job,omitempty"`
}

// callEffect is a row of a side effect: its scope and its record.
type callEffect struct {
	effectScope
	Effect tacklr.Effect `json:"effect"`
}

// effectEntry is the entry that logs rec, a record of sc.
func effectEntry(sc effectScope, rec tacklr.Effect) ledger.Entry {
	row := session.Row{Kind: rowEffect, Key: sc.Call + "/" + sc.Job + "/" + rec.Key, Value: encode(callEffect{effectScope: sc, Effect: rec})}
	return ledger.Entry{Kind: kindEffect, Changes: []session.RowChange{{Row: row}}}
}

// queued is a wake in the mailbox: the Seq of its entry, and the wake.
type queued struct {
	Seq  session.Seq
	Wake Wake
}

// wakeEntry is w as an entry of a session's log. A close clears the
// session's sealed credentials.
func wakeEntry(w Wake) ledger.Entry {
	e := ledger.Entry{Kind: kindWake, Value: encode(w)}
	if w.Kind == WakeClose {
		e.Secrets = []byte{}
	}
	return e
}

// encode is v as an entry's or a row's value. Every type the engine logs
// is plain data (host state is checked before it enters a session), so a
// value JSON cannot hold is a bug in the engine: it panics rather than log
// what it could not keep.
func encode(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("engine: a %T cannot be logged: %v", v, err))
	}
	return raw
}
