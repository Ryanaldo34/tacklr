package tacklr

import (
	"time"

	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// ErrorKind is the kind of an error, as a Retry names it: plain data, so
// a tool outside Go can name it too. A Go error has the kind of the first
// sentinel it is (errors.Is): a Go caller gives an error its kind by
// wrapping the sentinel (fmt.Errorf("charge: %w", ErrNetwork)).
type ErrorKind = fault.Kind

// The kinds of errors.
const (
	// KindCancelled is a cancelled context: it ends a retry, and nothing
	// records it.
	KindCancelled = fault.KindCancelled
	// KindAuthExpired is credential.ErrExpired: the user's credentials
	// expired. A side effect whose RetryOn has it refreshes, with the
	// agent host's Credentials, the ones a *credential.Expired names, else
	// the ones its attempt read (Attempt.Credential), each at most once
	// per attempt, and runs again at once with them, taking none of its
	// Attempts. Credentials that cannot refresh, and an expiry its RetryOn
	// does not refresh, end the side effect with a *credential.Expired
	// naming them, which nothing records: the call has no result, and its
	// session waits until an app renews them (Client.Renewed) or a
	// prompt or resume comes, then runs it again.
	KindAuthExpired = fault.KindAuthExpired
	// KindCorrection is ErrCorrection: an error the model fixes.
	KindCorrection = fault.KindCorrection
	// KindFailed is ErrFailed.
	KindFailed = fault.KindFailed
	// KindNetwork is ErrNetwork, and an attempt that ran out of its
	// Retry.Timeout.
	KindNetwork = fault.KindNetwork
	// KindRefused is a model's refusal: a content filter often clears.
	KindRefused = fault.KindRefused
	// KindInvalid is ErrInvalid: a bad request.
	KindInvalid = fault.KindInvalid
	// KindNotFound is ErrNotFound.
	KindNotFound = fault.KindNotFound
	// KindOther is any other error.
	KindOther = fault.KindOther
)

// KindOf is err's kind: that of the first sentinel of the kinds it is, in
// the order the kinds are listed, else KindOther.
func KindOf(err error) ErrorKind {
	return fault.KindOf(err)
}

// Retry is how a side effect of a tool (SideEffect) or a model request
// (ModelProfile.Retry) runs again when it fails. It is plain data: the
// engine decides each verdict and waits each backoff. An error of a kind
// in FailOn is fatal; one of a kind in RetryOn runs the work again after
// a backoff, until Attempts ran; any other error, and the last attempt's,
// is terminal. A cancel, and credentials that expired (KindAuthExpired),
// end it unrecorded.
type Retry struct {
	// Attempts is how many times the work runs at most; zero and one run
	// it once.
	Attempts int
	// Backoff is the wait after the first failed attempt (zero: a
	// second), doubled after each further one up to MaxBackoff (zero: 30
	// seconds).
	Backoff, MaxBackoff time.Duration
	// Timeout bounds each attempt (zero: none). An attempt that ran out
	// of it failed with KindNetwork.
	Timeout time.Duration
	// RetryOn are the kinds of errors that run the work again; nil is
	// KindNetwork, KindRefused and KindAuthExpired.
	RetryOn []ErrorKind
	// FailOn are the kinds of errors that fail a side effect's whole call
	// at once; nil is KindFailed.
	FailOn []ErrorKind
}

// EffectError is the terminal error of a side effect, as its record keeps
// it and SideEffect returns it, when it ran and on every rerun: the text
// and the kind of the error its last attempt failed with, and whether it
// failed its call. errors.Is matches the sentinel of its kind.
type EffectError = fault.EffectError
