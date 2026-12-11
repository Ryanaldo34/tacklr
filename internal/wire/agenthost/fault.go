package agenthost

import (
	"errors"
	"slices"
	"time"

	"github.com/ryanaldo34/tacklr/credential"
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

// RetryOf is r as the link carries it.
func RetryOf(r fault.Retry) Retry {
	return Retry{
		Attempts: r.Attempts, BackoffMS: ms(r.Backoff), MaxBackoffMS: ms(r.MaxBackoff), TimeoutMS: ms(r.Timeout),
		RetryOn: kindsAs[string](r.RetryOn), FailOn: kindsAs[string](r.FailOn),
	}
}

// Fault is the fault.Retry r carries.
func (r Retry) Fault() fault.Retry {
	return fault.Retry{
		Attempts: r.Attempts, Backoff: Duration(r.BackoffMS), MaxBackoff: Duration(r.MaxBackoffMS), Timeout: Duration(r.TimeoutMS),
		RetryOn: kindsAs[fault.Kind](r.RetryOn), FailOn: kindsAs[fault.Kind](r.FailOn),
	}
}

// kindsAs is in as a list of To: nil stays nil, the default, and an empty
// list stays empty, none.
func kindsAs[To, From ~string](in []From) []To {
	var out []To
	if in != nil {
		out = make([]To, 0, len(in))
	}
	for _, k := range in {
		out = append(out, To(k))
	}
	return out
}

func ms(d time.Duration) int { return int(d / time.Millisecond) }

// Duration is n milliseconds, as the link carries a duration.
func Duration(n int) time.Duration { return time.Duration(n) * time.Millisecond }

// ErrorOf is err as the link carries it: its kind and text, and the
// credentials it names when they lapsed.
func ErrorOf(err error) *Error {
	e := &Error{Kind: string(fault.KindOf(err)), Text: err.Error()}
	if exp, ok := errors.AsType[*credential.Expired](err); ok {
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

// Err is the error e carries: nil for none, a *credential.Expired for
// credentials it names as lapsed, else a *fault.EffectError of its kind,
// which errors.Is matches to the kind's sentinel.
func (e *Error) Err() error {
	switch {
	case e == nil:
		return nil
	case len(e.Expired) > 0:
		return &credential.Expired{Credentials: e.Expired}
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

// verdicts are the verdicts' names on the link.
var verdicts = [...]string{fault.VerdictRetry: VerdictRetry, fault.VerdictTerminal: VerdictTerminal, fault.VerdictFatal: VerdictFatal, fault.VerdictStop: VerdictStop}

// VerdictName is v's name on the link.
func VerdictName(v fault.Verdict) string { return verdicts[v] }

// VerdictOf is the verdict name names.
func VerdictOf(name string) fault.Verdict { return fault.Verdict(slices.Index(verdicts[:], name)) }
