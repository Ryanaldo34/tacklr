package engine

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/session"
)

// The kinds of a session's log entries besides its steps. A step's entry
// has the kind of its step (kindBegin through kindCancel, and
// ledger.KindCommit).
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
	// kindEnd is how the session ended.
	kindEnd ledger.Kind = "end"
	// kindClosed says the session is closed.
	kindClosed ledger.Kind = "closed"
	// kindDelivered says a task session's parent has its end.
	kindDelivered ledger.Kind = "delivered"
	// kindCleaned says the cleanup of a closed session ran.
	kindCleaned ledger.Kind = "cleaned"

	kindBegin  ledger.Kind = "begin"
	kindInfer  ledger.Kind = "infer"
	kindTools  ledger.Kind = "tools"
	kindEmit   ledger.Kind = "emit"
	kindJob    ledger.Kind = "job"
	kindNext   ledger.Kind = "next"
	kindStart  ledger.Kind = "start"
	kindCancel ledger.Kind = "cancel"
)

// record is a step's entry: its result, the error it ended with, and the
// wakes it took from the mailbox.
type record struct {
	Value json.RawMessage `json:"value,omitempty"`
	Err   *stepError      `json:"err,omitempty"`
	Taken []session.Seq   `json:"taken,omitempty"`
}

// step is a step's entry as a replay reads it. calls are the call entries
// of a Tools step, by index.
type step struct {
	kind  ledger.Kind
	rec   record
	calls map[int]recordedCall
}

// queued is a wake in the mailbox: the Seq of its entry, and the wake.
type queued struct {
	Seq  session.Seq  `json:"seq"`
	Wake session.Wake `json:"wake"`
}

// suspended is a suspend entry.
type suspended struct {
	State *sessionState `json:"state"`
	Mail  []queued      `json:"mail,omitempty"`
}

// ended is an end entry: the session's status and, for a task session, the
// end its parent gets.
type ended struct {
	Status session.Status  `json:"status"`
	Job    *session.JobEnd `json:"job,omitempty"`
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
	kind := session.KindOf(err)
	if kind == session.FailCancelled {
		err = context.Canceled
	}
	return &stepError{Text: err.Error(), Kind: kind}
}

// err is the error a replay gives the session: the sentinel of its kind,
// with its text.
func (e *stepError) err() error {
	switch {
	case e == nil:
		return nil
	case e.Kind == session.FailCancelled:
		return context.Canceled
	}
	return e.Kind.WithText(e.Text)
}

// recordedCall is a call as the log keeps it: the call, and the error that
// stopped it, which a Call does not carry.
type recordedCall struct {
	Index int         `json:"index"`
	Call  tacklr.Call `json:"call"`
	Err   *stepError  `json:"err,omitempty"`
}

// callEntry is call i's entry.
func callEntry(i int, c tacklr.Call) ledger.Entry {
	return ledger.Entry{Kind: kindCall, Value: encode(recordedCall{Index: i, Call: c, Err: encodeErr(c.Err)})}
}

func (r recordedCall) call() tacklr.Call {
	c := r.Call
	c.Err = r.Err.err()
	return c
}

// encode is v as an entry's value. Every type the engine logs is plain
// data (host state is checked by encodeState before it enters a session),
// so a value JSON cannot hold is a bug in the engine: it panics rather
// than log what it could not keep.
func encode(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("engine: a %T cannot be logged: %v", v, err))
	}
	return raw
}
