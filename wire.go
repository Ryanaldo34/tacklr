package tacklr

import (
	"errors"
	"slices"
	"time"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/wire/bundle"
)

// wireRetry is r as the bundle link carries it.
func wireRetry(r Retry) bundle.Retry {
	return bundle.Retry{
		Attempts: r.Attempts, BackoffMS: ms(r.Backoff), MaxBackoffMS: ms(r.MaxBackoff), TimeoutMS: ms(r.Timeout),
		RetryOn: kindsAs[string](r.RetryOn), FailOn: kindsAs[string](r.FailOn),
	}
}

// retryOf is the Retry w carries.
func retryOf(w bundle.Retry) Retry {
	return Retry{
		Attempts: w.Attempts, Backoff: duration(w.BackoffMS), MaxBackoff: duration(w.MaxBackoffMS), Timeout: duration(w.TimeoutMS),
		RetryOn: kindsAs[ErrorKind](w.RetryOn), FailOn: kindsAs[ErrorKind](w.FailOn),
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

func duration(n int) time.Duration { return time.Duration(n) * time.Millisecond }

// wireError is err as the bundle link carries it: its kind and text, and
// the credentials it names when they lapsed.
func wireError(err error) *bundle.Error {
	e := &bundle.Error{Kind: string(KindOf(err)), Text: err.Error()}
	if exp, ok := errors.AsType[*credential.Expired](err); ok {
		e.Expired = exp.Credentials
	}
	return e
}

// wireEffect is a side effect's terminal error as the bundle link carries
// it; nil for none.
func wireEffect(e *EffectError) *bundle.Error {
	if e == nil {
		return nil
	}
	return &bundle.Error{Kind: string(e.Kind), Text: e.Text, Fatal: e.Fatal}
}

// errorOf is the error e carries: nil for none, a *credential.Expired for
// credentials it names as lapsed, else an *EffectError of its kind, which
// errors.Is matches to the kind's sentinel.
func errorOf(e *bundle.Error) error {
	switch {
	case e == nil:
		return nil
	case len(e.Expired) > 0:
		return &credential.Expired{Credentials: e.Expired}
	}
	return effectErrorOf(e)
}

// effectErrorOf is the side effect's terminal error e carries; nil for
// none.
func effectErrorOf(e *bundle.Error) *EffectError {
	if e == nil {
		return nil
	}
	return &EffectError{Text: e.Text, Kind: ErrorKind(e.Kind), Fatal: e.Fatal}
}

// The names of the tool permissions on the bundle link.
var permissions = []struct {
	name string
	p    ToolPermission
}{{"read", ReadPermission}, {"write", WritePermission}, {"execute", ExecutePermission}}

// accessOf is the access names grant.
func accessOf(names []string) ToolAccess {
	var a ToolAccess
	for _, p := range permissions {
		if slices.Contains(names, p.name) {
			a |= ToolAccess(p.p)
		}
	}
	return a
}

// accessNames are the names of the permissions a grants.
func accessNames(a ToolAccess) []string {
	names := []string{}
	for _, p := range permissions {
		if a.Allows(p.p) {
			names = append(names, p.name)
		}
	}
	return names
}
