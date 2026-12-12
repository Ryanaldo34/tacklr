package engine

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// retries reports whether r runs work that failed with an error of kind
// again: its RetryOn, or the default (network, refused and auth_expired),
// has it.
func retries(r agenthost.Retry, kind fault.Kind) bool {
	retryOn := r.RetryOn
	if retryOn == nil {
		retryOn = []fault.Kind{fault.KindNetwork, fault.KindRefused, fault.KindAuthExpired}
	}
	return slices.Contains(retryOn, kind)
}

// verdict is what follows the failed-th failed attempt, from 1, of work
// under r that failed with an error of kind: its verdict on the link
// (agenthost.VerdictRetry, VerdictTerminal, VerdictFatal or VerdictStop),
// and the backoff before the next attempt when it runs again. A cancel
// and credentials that expired stop it; a kind in FailOn (default:
// failed) is fatal; one r retries runs again until Attempts ran; any
// other error is terminal.
func verdict(r agenthost.Retry, failed int, kind fault.Kind) (string, time.Duration) {
	failOn := r.FailOn
	if failOn == nil {
		failOn = []fault.Kind{fault.KindFailed}
	}
	switch {
	case kind == fault.KindCancelled || kind == fault.KindAuthExpired:
		return agenthost.VerdictStop, 0
	case slices.Contains(failOn, kind):
		return agenthost.VerdictFatal, 0
	case !retries(r, kind) || failed >= r.Attempts:
		return agenthost.VerdictTerminal, 0
	}
	return agenthost.VerdictRetry, Backoff(agenthost.Duration(r.BackoffMS), agenthost.Duration(r.MaxBackoffMS), failed)
}

// Backoff is the wait after the failed-th failed attempt, from 1: base
// (zero: a second), doubled after each further one up to ceiling (zero:
// 30 seconds).
func Backoff(base, ceiling time.Duration, failed int) time.Duration {
	d := cmp.Or(max(base, 0), time.Second)
	ceiling = cmp.Or(max(ceiling, 0), 30*time.Second)
	for range failed - 1 {
		d = min(d*2, ceiling)
	}
	return min(d, ceiling)
}

// attempts runs attempt until it succeeds or fail ends it. failed is how
// many attempts failed before; after each failed attempt, fail gets the
// count of failed attempts and the error, and gives the wait before the
// next attempt, or the error that ends the run. Each attempt runs in ctx
// bounded by timeout (zero: none); an attempt that ran out of a deadline,
// its own or one of its requests', failed on the network. A cancel of
// ctx ends the run with ctx's error, unless the attempt it came during
// succeeded.
func attempts(ctx context.Context, timeout time.Duration, failed int, attempt func(ctx context.Context) error, fail func(failed int, err error) (time.Duration, error)) error {
	for {
		attemptCtx, cancel := ctx, context.CancelFunc(func() {})
		if timeout > 0 {
			attemptCtx, cancel = context.WithTimeout(ctx, timeout)
		}
		err := attempt(attemptCtx)
		if err != nil && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			err = fault.Network(err)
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

// retried runs attempt under r until it succeeds, or until an error that
// does not run it again: it runs again after a backoff on an error of a
// kind r retries until Attempts ran. A cancel of ctx ends it with ctx's
// error.
func retried(ctx context.Context, r agenthost.Retry, attempt func(ctx context.Context) error) error {
	return attempts(ctx, agenthost.Duration(r.TimeoutMS), 0, attempt, func(failed int, err error) (time.Duration, error) {
		v, wait := verdict(r, failed, fault.KindOf(err))
		if v != agenthost.VerdictRetry {
			return 0, err
		}
		return wait, nil
	})
}
