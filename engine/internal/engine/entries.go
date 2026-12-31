package engine

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/session"
)

// The kinds of a session's log entries.
const (
	// kindWake is a wake that reached the session: a prompt, a resume, a
	// cancel, a close, a job's end or lapse, or renewed credentials.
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
	// ended, or one of its failed attempts (SideEffect), or a job's
	// end: it puts the record (rowEffect).
	kindEffect ledger.Kind = "effect"
)

// The kinds of the State rows the engine owns, beside the harness's.
const (
	// rowEngine is the one row of the session's state (sessionState).
	rowEngine = "engine"
	// rowSpan is the context of the span of the session's running turn,
	// which each step, job and specialist the turn starts runs in.
	rowSpan = "span"
	// rowCall is one call of the Tools step the session waits on that ran
	// (a roundCall), keyed by its id; the step's own entry deletes them.
	rowCall = "call"
	// rowEffect is the record of one side effect of a call of the open
	// round or with a running job (a callEffect), keyed by effectScope.key;
	// a step's entry deletes those of the calls that are neither.
	rowEffect = "effect"
	// rowCreate is the request that created the session (a
	// session.Create), which a host's create of a session that exists is
	// compared with; a specialist a call started has none.
	rowCreate = "create"
	// rowPrompts is how many prompts the session took: the Number of its
	// latest (session.Prompt.Number).
	rowPrompts = "prompts"
	// rowCommand is a command the session took (wake.Command), keyed by
	// its ID, with its kind.
	rowCommand = "command"
)

// effectScope is whose side effects records are: a call's, or with Job
// the job of the call by that key.
type effectScope struct {
	Call string `json:"call"`
	Job  string `json:"job,omitempty"`
}

// key is the row key of the record of side effect key of sc.
func (sc effectScope) key(key string) string {
	return sc.Call + "/" + sc.Job + "/" + key
}

// callEffect is a row of a side effect: its scope and its record.
type callEffect struct {
	effectScope
	Effect effect `json:"effect"`
}

// effectEntry is the entry that logs rec, a record of sc.
func effectEntry(sc effectScope, rec effect) ledger.Entry {
	row := ledger.Row{Kind: rowEffect, Key: sc.key(rec.Key), Value: encode(callEffect{effectScope: sc, Effect: rec})}
	return ledger.Entry{Kind: kindEffect, Changes: []ledger.RowChange{{Row: row}}}
}

// queued is a wake in the mailbox: the Seq of its entry, and the wake.
type queued struct {
	Seq  session.Seq
	Wake wake
}

// mailbox is session id's mailbox in store: the wakes logged after taken,
// through to. It fails for a wake the engine did not write.
func mailbox(ctx context.Context, store ledger.Store, id session.ID, taken, to session.Seq) ([]queued, error) {
	wakes, err := store.Read(ctx, id, taken+1, to, kindWake)
	if err != nil {
		return nil, err
	}
	mail := make([]queued, len(wakes))
	for i, en := range wakes {
		mail[i].Seq = en.Seq
		if err := decode(id, fmt.Sprintf("entry %d", en.Seq), en.Value, &mail[i].Wake); err != nil {
			return nil, err
		}
	}
	return mail, nil
}

// wakeEntry is w as an entry of a session's log.
func wakeEntry(w wake) ledger.Entry {
	return ledger.Entry{Kind: kindWake, Value: encode(w)}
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

// decode reads v, the value of what, from raw: a value of session id's
// log the engine did not write fails.
func decode(id session.ID, what string, raw []byte, v any) error {
	if err := json.Unmarshal(raw, v); err != nil {
		return fmt.Errorf("session %s: %s does not read: %w", id, what, err)
	}
	return nil
}
