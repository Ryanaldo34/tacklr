package tacklr

import (
	"testing"
	"time"
)

// TestRetry_backsOffFromASecondDoublingUpToThirtySeconds: a Retry with no
// backoff waits a second after the first failed attempt, doubles each
// wait after that, and waits at most 30 seconds.
func TestRetry_backsOffFromASecondDoublingUpToThirtySeconds(t *testing.T) {
	t.Parallel()
	r := Retry{Attempts: 10}
	for failed, want := range map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 5: 16 * time.Second, 6: 30 * time.Second, 9: 30 * time.Second} {
		v, got := r.next(failed, KindNetwork)

		if v != verdictRetry || got != want {
			t.Errorf("after %d failed attempts: verdict %d, wait %v; want a retry after %v", failed, v, got, want)
		}
	}
}
