package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// TestAttempts_aCancelDuringABackoffEndsTheRun: a run whose context ends
// while it waits to run again ends with the context's error, after the
// one attempt.
func TestAttempts_aCancelDuringABackoffEndsTheRun(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	runs := 0

	err := attempts(ctx, 0, 0, func(context.Context) error {
		runs++
		return fault.ErrNetwork
	}, func(int, error) (time.Duration, error) {
		cancel()
		return time.Hour, nil
	})

	if !errors.Is(err, context.Canceled) || runs != 1 {
		t.Fatalf("run %v after %d attempts; want the cancel after one", err, runs)
	}
}

// TestBackoff_waitsFromASecondDoublingUpToThirtySeconds: with no base
// and no ceiling, the wait is a second after the first failed attempt,
// doubles after each one after that, and is at most 30 seconds.
func TestBackoff_waitsFromASecondDoublingUpToThirtySeconds(t *testing.T) {
	t.Parallel()
	for failed, want := range map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 6: 30 * time.Second} {
		if got := Backoff(0, 0, failed); got != want {
			t.Errorf("after %d failed attempts: wait %v; want %v", failed, got, want)
		}
	}
}

// TestRetried_anAttemptThatRanOutOfItsTimeoutFailedOnTheNetwork: an
// attempt that ran out of its retry's timeout runs again as a network
// failure.
func TestRetried_anAttemptThatRanOutOfItsTimeoutFailedOnTheNetwork(t *testing.T) {
	t.Parallel()
	runs := 0

	err := retried(t.Context(), agenthost.Retry{Attempts: 2, BackoffMS: 1, TimeoutMS: 1}, func(ctx context.Context) error {
		runs++
		if runs == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})

	if err != nil || runs != 2 {
		t.Fatalf("run %v after %d attempts; want it to succeed on the second", err, runs)
	}
}
