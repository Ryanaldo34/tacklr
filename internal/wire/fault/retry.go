package fault

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/ryanaldo34/tacklr/telemetry"
)

// Retry is how a unit of work that fails runs again: a side effect of a
// tool or a model request. It is plain data. An error of a kind in FailOn
// is fatal; one of a kind in RetryOn runs the work again after a backoff,
// until Attempts ran; any other error, and the last attempt's, is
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
	RetryOn []Kind
	// FailOn are the kinds of errors that fail a side effect's whole call
	// at once; nil is KindFailed.
	FailOn []Kind
}

// Verdict is what follows a failed attempt.
type Verdict int

const (
	// VerdictRetry runs the work again after a backoff.
	VerdictRetry Verdict = iota
	// VerdictTerminal ends the work with its error, for the caller.
	VerdictTerminal
	// VerdictFatal ends the work and fails its call.
	VerdictFatal
	// VerdictStop ends the work with its error, and nothing records it: a
	// cancel, or the user's credentials expired.
	VerdictStop
)

// Then is what an attempt loop does after v: wait before the next
// attempt, end with ended (terminal or fatal), or end with err, the
// attempt's own error (stop).
func (v Verdict) Then(wait time.Duration, ended *EffectError, err error) (time.Duration, error) {
	switch v {
	case VerdictRetry:
		return wait, nil
	case VerdictStop:
		return 0, err
	}
	return 0, ended
}

// Retries reports whether an error of kind runs the work again: RetryOn,
// or its default, has it.
func (r Retry) Retries(kind Kind) bool {
	retryOn := r.RetryOn
	if retryOn == nil {
		retryOn = []Kind{KindNetwork, KindRefused, KindAuthExpired}
	}
	return slices.Contains(retryOn, kind)
}

// Next is what follows the failed-th failed attempt, from 1, which
// failed with an error of kind, and the backoff before the next attempt
// when it runs again.
func (r Retry) Next(failed int, kind Kind) (Verdict, time.Duration) {
	failOn := r.FailOn
	if failOn == nil {
		failOn = []Kind{KindFailed}
	}
	switch {
	case kind == KindCancelled || kind == KindAuthExpired:
		return VerdictStop, 0
	case slices.Contains(failOn, kind):
		return VerdictFatal, 0
	case !r.Retries(kind) || failed >= r.Attempts:
		return VerdictTerminal, 0
	}
	return VerdictRetry, r.Wait(failed)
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

// Loop runs attempt until it succeeds or fail ends it. failed is how many
// attempts failed before; after each failed attempt, fail gets the count
// of failed attempts and the error, and gives the wait before the next
// attempt, or the error that ends the run. Each attempt runs in ctx
// bounded by Timeout; an attempt that ran out of a deadline, its own or
// one of its requests', failed on the network. A cancel of ctx ends the run with ctx's error, unless the
// attempt it came during succeeded.
func (r Retry) Loop(ctx context.Context, failed int, attempt func(ctx context.Context) error, fail func(failed int, err error) (time.Duration, error)) error {
	for {
		attemptCtx, cancel := ctx, context.CancelFunc(func() {})
		if r.Timeout > 0 {
			attemptCtx, cancel = context.WithTimeout(ctx, r.Timeout)
		}
		err := attempt(attemptCtx)
		if err != nil && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			err = Network(err)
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
		if err := Sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// Sleep waits d, or until ctx ends: then it returns ctx's error.
func Sleep(ctx context.Context, d time.Duration) error {
	waited, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	<-waited.Done()
	return ctx.Err()
}

// Run runs attempt until it succeeds, or until an error that does not
// run it again: it runs again after a backoff on an error of a kind in
// RetryOn until Attempts ran. A cancel of ctx ends it with ctx's error.
func (r Retry) Run(ctx context.Context, attempt func(ctx context.Context) error) error {
	return r.Loop(ctx, 0, attempt, func(failed int, err error) (time.Duration, error) {
		v, wait := r.Next(failed, KindOf(err))
		if v != VerdictRetry {
			return 0, err
		}
		return wait, nil
	})
}
