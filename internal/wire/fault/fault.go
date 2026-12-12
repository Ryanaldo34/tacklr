// Package fault is the error vocabulary the engine and the agent host
// share across their link: the kinds of errors, their sentinels, the
// terminal error of a side effect, and how failed work runs again
// (Retry). An error keeps its kind across the link, so errors.Is works on
// both sides.
package fault

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/ryanaldo34/tacklr/credential"
)

// Kind is the kind of an error, as a Retry names it: plain data, so a
// tool outside Go can name it too. A Go error has the kind of the first
// sentinel of kinds it is (errors.Is): a Go caller gives an error its kind
// by wrapping the sentinel (fmt.Errorf("charge: %w", ErrNetwork)).
type Kind string

// The kinds of errors.
const (
	// KindCancelled is a cancelled context: it ends a retry, and nothing
	// records it.
	KindCancelled Kind = "cancelled"
	// KindAuthExpired is credential.ErrExpired: the user's credentials
	// expired. A side effect whose RetryOn has it refreshes the ones a
	// *credential.Expired names, else the ones its attempt read, each at
	// most once per attempt, and runs again at once with them, taking none
	// of its Attempts. Credentials that cannot refresh, and an expiry its
	// RetryOn does not refresh, end the side effect with a
	// *credential.Expired naming them, which nothing records: the call has
	// no result, and its session waits until the host renews them or a
	// prompt or resume comes, then runs it again.
	KindAuthExpired Kind = "auth_expired"
	// KindCorrection is ErrCorrection: an error the model fixes.
	KindCorrection Kind = "correction"
	// KindFailed is ErrFailed.
	KindFailed Kind = "failed"
	// KindNetwork is ErrNetwork, and an attempt that ran out of its
	// Retry.Timeout.
	KindNetwork Kind = "network"
	// KindRefused is ErrRefused: a content filter often clears.
	KindRefused Kind = "refused"
	// KindInvalid is ErrInvalid: a bad request.
	KindInvalid Kind = "invalid"
	// KindNotFound is ErrNotFound.
	KindNotFound Kind = "not_found"
	// KindOther is any other error.
	KindOther Kind = "other"
)

// Coarse categories for errors.Is. Wrap a specific message at the call
// site (fmt.Errorf("tool %q: %w", name, ErrNotFound)) instead of a
// sentinel per situation. Each is the sentinel of a Kind.
//
// ErrCorrection is a model-facing tool failure: Error() is the correction
// the model should follow. Construct with Correction. ErrFailed is a
// service failure, which fails a side effect's whole call (Retry.FailOn).
// ErrNetwork is a transport failure: the dial, the read, a timeout, or an
// upstream 408, 429, or 5xx, which a Retry runs again; mark one with
// Network. ErrRefused is a model's refusal.
var (
	ErrNotFound   = errors.New("not found")
	ErrInvalid    = errors.New("invalid")
	ErrFailed     = errors.New("failed")
	ErrCorrection = errors.New("correction")
	ErrNetwork    = errors.New("network")
	ErrRefused    = errors.New("model refused")
)

// sentinel is the error of a kind.
type sentinel struct {
	kind Kind
	err  error
}

// kinds are the sentinels of the kinds, in the order KindOf tries them.
var kinds = []sentinel{
	{KindCancelled, context.Canceled},
	{KindAuthExpired, credential.ErrExpired},
	{KindCorrection, ErrCorrection},
	{KindFailed, ErrFailed},
	{KindNetwork, ErrNetwork},
	{KindRefused, ErrRefused},
	{KindInvalid, ErrInvalid},
	{KindNotFound, ErrNotFound},
}

// KindOf is err's kind: that of the first of the kinds' sentinels it is,
// in the order the kinds are listed, else KindOther.
func KindOf(err error) Kind {
	for _, k := range kinds {
		if errors.Is(err, k.err) {
			return k.kind
		}
	}
	return KindOther
}

type networkError struct{ error }

func (e networkError) Unwrap() error { return e.error }

func (e networkError) Is(target error) bool { return target == ErrNetwork }

// Network marks err as a transport failure. The text stays err.Error().
func Network(err error) error {
	return networkError{err}
}

// correctionError is a model-facing tool failure. Error() is what the
// model sees (what failed and how to correct it). Unwrap is the cause.
type correctionError struct {
	msg   string
	cause error
}

func (e *correctionError) Error() string { return e.msg }

func (e *correctionError) Unwrap() error { return e.cause }

func (e *correctionError) Is(target error) bool { return target == ErrCorrection }

// Correction is cause with the model-facing text msg: Error() is msg, and
// errors.Is matches ErrCorrection and cause.
func Correction(cause error, msg string) error {
	return &correctionError{msg: msg, cause: cause}
}

// Correctionf is Correction with fmt.Sprintf.
func Correctionf(cause error, format string, args ...any) error {
	return Correction(cause, fmt.Sprintf(format, args...))
}

// EffectError is the terminal error of a side effect, as its record keeps
// it and a side effect returns it, when it ran and on every rerun: the
// text and the kind of the error its last attempt failed with, and
// whether it failed its call. errors.Is matches the sentinel of its kind.
type EffectError struct {
	Text  string `json:"text"`
	Kind  Kind   `json:"kind"`
	Fatal bool   `json:"fatal,omitempty"`
}

func (e *EffectError) Error() string { return e.Text }

func (e *EffectError) Is(target error) bool {
	i := slices.IndexFunc(kinds, func(k sentinel) bool { return k.kind == e.Kind })
	return i >= 0 && kinds[i].err == target
}

// RetryableStatus reports an HTTP status that clears on its own, so the
// same request may succeed later: a timeout, a rate limit, or a server or
// gateway failure. A client gives such a failure the kind ErrNetwork.
func RetryableStatus(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500
}
