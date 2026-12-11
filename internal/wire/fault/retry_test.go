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
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	attempts := 0

	err := fault.Retry{Attempts: 3, Backoff: time.Hour}.Run(ctx, func(context.Context) error {
		attempts++
		return fault.ErrNetwork
	})

	if !errors.Is(err, context.DeadlineExceeded) || attempts != 1 {
		t.Fatalf("run %v after %d attempts; want the deadline after one", err, attempts)
	}
}

// TestRetry_waitsFromASecondDoublingUpToThirtySeconds: a Retry with no
// backoff waits a second after the first failed attempt, doubles each
// wait after that, and waits at most 30 seconds.
func TestRetry_waitsFromASecondDoublingUpToThirtySeconds(t *testing.T) {
	t.Parallel()
	for failed, want := range map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 5: 16 * time.Second, 6: 30 * time.Second, 9: 30 * time.Second} {
		if got := (fault.Retry{}).Wait(failed); got != want {
			t.Errorf("after %d failed attempts: wait %v; want %v", failed, got, want)
		}
	}
}
