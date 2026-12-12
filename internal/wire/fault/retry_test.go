package fault_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// TestRetry_aCancelDuringABackoffEndsTheRun: a run whose context ends
// while it waits to run again ends with the context's error, after the
// one attempt.
func TestRetry_aCancelDuringABackoffEndsTheRun(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	attempts := 0

	err := fault.Retry{}.Loop(ctx, 0, func(context.Context) error {
		attempts++
		return fault.ErrNetwork
	}, func(int, error) (time.Duration, error) {
		cancel()
		return time.Hour, nil
	})

	if !errors.Is(err, context.Canceled) || attempts != 1 {
		t.Fatalf("run %v after %d attempts; want the cancel after one", err, attempts)
	}
}

// TestRetry_waitsFromASecondDoublingUpToThirtySeconds: a Retry with no
// backoff waits a second after the first failed attempt, doubles each
// wait after that, and waits at most 30 seconds.
func TestRetry_waitsFromASecondDoublingUpToThirtySeconds(t *testing.T) {
	t.Parallel()
	for failed, want := range map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 6: 30 * time.Second} {
		if got := (fault.Retry{}).Wait(failed); got != want {
			t.Errorf("after %d failed attempts: wait %v; want %v", failed, got, want)
		}
	}
}

// TestRetry_anAttemptThatRanOutOfADeadlineFailedOnTheNetwork: an attempt
// that ends with a deadline exceeded runs again as a network failure.
func TestRetry_anAttemptThatRanOutOfADeadlineFailedOnTheNetwork(t *testing.T) {
	t.Parallel()
	attempts := 0

	err := fault.Retry{Attempts: 2, Backoff: time.Nanosecond}.Run(t.Context(), func(context.Context) error {
		attempts++
		if attempts == 1 {
			return context.DeadlineExceeded
		}
		return nil
	})

	if err != nil || attempts != 2 {
		t.Fatalf("run %v after %d attempts; want it to succeed on the second", err, attempts)
	}
}
