package engine

import (
	"encoding/json"
	"fmt"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/session"
)

// The kinds of a session's log entries besides its steps. A step's entry
// has the kind of its step (kindBegin through kindCancel).
const (
	// kindWake is a wake that reached the session: a prompt, a resume, a
	// cancel, a close or a job's end.
	kindWake ledger.Kind = "wake"
	// kindEvent is a durable event of the session, for its subscribers.
	kindEvent ledger.Kind = "event"
	// kindSuspend is the session's State when its goroutine stopped, and the
	// wakes it had not taken: a run starts from the last one.
	kindSuspend ledger.Kind = "suspend"
	// kindCall is one call of a Tools step: how its run ended.
	kindCall ledger.Kind = "call"

	kindBegin   ledger.Kind = "begin"
	kindCommit  ledger.Kind = "commit"
	kindEnd     ledger.Kind = "end"
	kindDeliver ledger.Kind = "deliver"
	kindClean   ledger.Kind = "clean"
	kindInfer   ledger.Kind = "infer"
	kindTools   ledger.Kind = "tools"
	kindEmit    ledger.Kind = "emit"
	kindRun     ledger.Kind = "run"
	kindNext    ledger.Kind = "next"
	kindStart   ledger.Kind = "start"
	kindCancel  ledger.Kind = "cancel"
)

// record is the value of a step's entry, and of a call's: its result, the
// error it ended with, the wakes it took from the mailbox, and a call's
// index in its round.
type record struct {
	Value json.RawMessage `json:"value,omitempty"`
	Err   *stepError      `json:"err,omitempty"`
	Taken []session.Seq   `json:"taken,omitempty"`
	Index int             `json:"index,omitempty"`
}

// step is a step's entry as a replay reads it. calls are the calls of a
// Tools step that ended, by index.
type step struct {
	kind  ledger.Kind
	rec   record
	calls map[int]tacklr.Call
}

// queued is a wake in the mailbox: the Seq of its entry, and the wake.
type queued struct {
	Seq  session.Seq `json:"seq"`
	Wake Wake        `json:"wake"`
}

// suspended is a suspend entry.
type suspended struct {
	State *sessionState `json:"state"`
	Mail  []queued      `json:"mail,omitempty"`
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

// err is the error a replay gives the session: a failure of its kind, with
// its text.
func (e *stepError) err() error {
	if e == nil {
		return nil
	}
	return e.Kind.WithText(e.Text)
}

// callEntry is call i's entry: the call, and the error that stopped it,
// which a Call does not carry.
func callEntry(i int, c tacklr.Call) ledger.Entry {
	return ledger.Entry{Kind: kindCall, Value: encode(record{Index: i, Value: encode(c), Err: encodeErr(c.Err)})}
}

// encode is v as an entry's value. Every type the engine logs is plain
// data (host state is checked by checkState before it enters a session),
// so a value JSON cannot hold is a bug in the engine: it panics rather
// than log what it could not keep.
func encode(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("engine: a %T cannot be logged: %v", v, err))
	}
	return raw
}
