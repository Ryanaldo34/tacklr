package tacklr

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// ErrorKind is the kind of an error, as a Retry names it: plain data, so
// a tool outside Go can name it too. A Go error has the kind of the first
// sentinel of kinds it is (errors.Is): a Go caller gives an error its kind
// by wrapping the sentinel (fmt.Errorf("charge: %w", ErrNetwork)).
type ErrorKind string

// The kinds of errors.
const (
	// KindCancelled is a cancelled context: it ends a retry, and nothing
	// records it.
	KindCancelled ErrorKind = "cancelled"
	// KindAuthExpired is credential.ErrExpired: the user's credentials expired.
	// A side effect whose RetryOn has it refreshes, with the host's
	// Credentials, the ones a *credential.Expired names, else the ones its
	// attempt read (Attempt.Credential), each at most once per attempt,
	// and runs again at once with them, taking none of its Attempts.
	// Credentials that cannot refresh, and an expiry its RetryOn does not
	// refresh, end the side effect with a *credential.Expired naming them,
	// which nothing records: the call has no result, and its session
	// waits until the host renews them (engine.Engine.Renewed) or a
	// prompt or resume comes, then runs it again.
	KindAuthExpired ErrorKind = "auth_expired"
	// KindCorrection is ErrCorrection: an error the model fixes.
	KindCorrection ErrorKind = "correction"
	// KindFailed is ErrFailed.
	KindFailed ErrorKind = "failed"
	// KindNetwork is ErrNetwork, and an attempt that ran out of its
	// Retry.Timeout.
	KindNetwork ErrorKind = "network"
	// KindRefused is model.ErrModelRefused: a content filter often
	// clears.
	KindRefused ErrorKind = "refused"
	// KindInvalid is ErrInvalid: a bad request.
	KindInvalid ErrorKind = "invalid"
	// KindNotFound is ErrNotFound.
	KindNotFound ErrorKind = "not_found"
	// KindOther is any other error.
	KindOther ErrorKind = "other"
)

// sentinel is the error of a kind.
type sentinel struct {
	kind ErrorKind
	err  error
}

// kinds are the sentinels of the kinds, in the order KindOf tries them.
var kinds = []sentinel{
	{KindCancelled, context.Canceled},
	{KindAuthExpired, credential.ErrExpired},
	{KindCorrection, ErrCorrection},
	{KindFailed, ErrFailed},
	{KindNetwork, ErrNetwork},
	{KindRefused, model.ErrModelRefused},
	{KindInvalid, ErrInvalid},
	{KindNotFound, ErrNotFound},
}

// KindOf is err's kind: that of the first of the kinds' sentinels it is,
// in the order the kinds are listed, else KindOther.
func KindOf(err error) ErrorKind {
	for _, k := range kinds {
		if errors.Is(err, k.err) {
			return k.kind
		}
	}
	return KindOther
}

// Retry is how a unit of work that fails runs again: a side effect of a
// tool (SideEffect) or a model request (AgentOptions.ModelRetry). It is
// plain data. An error of a kind
// in FailOn is fatal; one of a kind in RetryOn runs the work again after a
// backoff, until Attempts ran; any other error, and the last attempt's, is
// terminal. A cancel, and credentials that expired (KindAuthExpired), end
// it unrecorded.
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

// verdict is what follows a failed attempt.
type verdict int

const (
	// verdictRetry runs the work again after a backoff.
	verdictRetry verdict = iota
	// verdictTerminal ends the work with its error, for the caller.
	verdictTerminal
	// verdictFatal ends the work and fails its call.
	verdictFatal
	// verdictStop ends the work with its error, and nothing records it: a
	// cancel, or the user's credentials expired.
	verdictStop
)

// verdicts are the verdicts' names on the agent host link.
var verdicts = [...]string{verdictRetry: agenthost.VerdictRetry, verdictTerminal: agenthost.VerdictTerminal, verdictFatal: agenthost.VerdictFatal, verdictStop: agenthost.VerdictStop}

// then is what an attempt loop does after v: wait before the next attempt,
// end with ended (terminal or fatal), or end with err, the attempt's own
// error (stop).
func (v verdict) then(wait time.Duration, ended *EffectError, err error) (time.Duration, error) {
	switch v {
	case verdictRetry:
		return wait, nil
	case verdictStop:
		return 0, err
	}
	return 0, ended
}

// retryOn is RetryOn, or its default.
func (r Retry) retryOn() []ErrorKind {
	if r.RetryOn == nil {
		return []ErrorKind{KindNetwork, KindRefused, KindAuthExpired}
	}
	return r.RetryOn
}

// next is what follows the failed-th failed attempt, from 1, which
// failed with an error of kind, and the backoff before the next attempt
// when it runs again.
func (r Retry) next(failed int, kind ErrorKind) (verdict, time.Duration) {
	failOn := r.FailOn
	if failOn == nil {
		failOn = []ErrorKind{KindFailed}
	}
	switch {
	case kind == KindCancelled || kind == KindAuthExpired:
		return verdictStop, 0
	case slices.Contains(failOn, kind):
		return verdictFatal, 0
	case !slices.Contains(r.retryOn(), kind) || failed >= r.Attempts:
		return verdictTerminal, 0
	}
	return verdictRetry, r.Wait(failed)
}

// Wait is the backoff after the failed-th failed attempt, from 1: Backoff
// (zero: a second), doubled after each further one up to MaxBackoff
// (zero: 30 seconds).
func (r Retry) Wait(failed int) time.Duration {
	d := cmp.Or(max(r.Backoff, 0), time.Second)
	ceiling := cmp.Or(max(r.MaxBackoff, 0), 30*time.Second)
	for range failed - 1 {
		d = min(d*2, ceiling)
	}
	return min(d, ceiling)
}

// loop runs attempt until it succeeds or fail ends it. failed is how many
// attempts failed before; after each failed attempt, fail gets the count
// of failed attempts and the error, and gives the wait before the next
// attempt, or the error that ends the run. Each attempt runs in ctx
// bounded by Timeout; an attempt that ran out of it failed on the
// network. A cancel of ctx ends the run with ctx's error, unless the
// attempt it came during succeeded.
func (r Retry) loop(ctx context.Context, failed int, attempt func(ctx context.Context) error, fail func(failed int, err error) (time.Duration, error)) error {
	for {
		attemptCtx, cancel := ctx, context.CancelFunc(func() {})
		if r.Timeout > 0 {
			attemptCtx, cancel = context.WithTimeout(ctx, r.Timeout)
		}
		err := attempt(attemptCtx)
		if err != nil && ctx.Err() == nil && attemptCtx.Err() != nil {
			err = model.Network(err)
		}
		cancel()
		switch {
		case err == nil:
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		}
		failed++
		wait, end := fail(failed, err)
		if end != nil {
			return end
		}
		slog.WarnContext(ctx, "attempt failed, running again", "area", telemetry.AreaHarness, "failed", failed, "backoff", wait, "error", err)
		if err := sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// sleep waits d, or until ctx ends: then it returns ctx's error.
func sleep(ctx context.Context, d time.Duration) error {
	waited, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	<-waited.Done()
	return ctx.Err()
}

// Run runs attempt until it succeeds, or until an error that does not
// run it again: it runs again after a backoff on an error of a kind in
// RetryOn until Attempts ran (Retry). A cancel of ctx ends it with ctx's
// error.
func (r Retry) Run(ctx context.Context, attempt func(ctx context.Context) error) error {
	return r.loop(ctx, 0, attempt, func(failed int, err error) (time.Duration, error) {
		v, wait := r.next(failed, KindOf(err))
		if v != verdictRetry {
			return 0, err
		}
		return wait, nil
	})
}
