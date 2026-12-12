package agenthost

import (
	"errors"
	"time"

	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// The names of a tool's access on the link.
const (
	AccessRead    = "read"
	AccessWrite   = "write"
	AccessExecute = "execute"
)

// The statuses of a Todo.
const (
	TodoPending    = "pending"
	TodoInProgress = "in_progress"
	TodoCompleted  = "completed"
)

// Duration is n milliseconds, as the link carries a duration.
func Duration(n int) time.Duration { return time.Duration(n) * time.Millisecond }

// ErrorOf is err as the link carries it: its kind and text, and the
// credentials it names when they lapsed.
func ErrorOf(err error) *Error {
	e := &Error{Kind: string(fault.KindOf(err)), Text: err.Error()}
	if exp, ok := errors.AsType[*fault.Expired](err); ok {
		e.Expired = exp.Credentials
	}
	return e
}

// EffectErrorOf is a side effect's terminal error as the link carries it;
// nil for none.
func EffectErrorOf(e *fault.EffectError) *Error {
	if e == nil {
		return nil
	}
	return &Error{Kind: string(e.Kind), Text: e.Text, Fatal: e.Fatal}
}

// Err is the error e carries: nil for none, a *fault.Expired for
// credentials it names as lapsed, else a *fault.EffectError of its kind,
// which errors.Is matches to the kind's sentinel.
func (e *Error) Err() error {
	switch {
	case e == nil:
		return nil
	case len(e.Expired) > 0:
		return &fault.Expired{Credentials: e.Expired}
	}
	return e.Effect()
}

// Effect is the side effect's terminal error e carries; nil for none.
func (e *Error) Effect() *fault.EffectError {
	if e == nil {
		return nil
	}
	return &fault.EffectError{Text: e.Text, Kind: fault.Kind(e.Kind), Fatal: e.Fatal}
}
