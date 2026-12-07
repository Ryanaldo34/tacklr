package tacklr_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
)

// TestInfer_aModelRequestRunsAgainAsModelRetrySays: a request the model
// refused runs again after a backoff by default, and the reply of the next
// is the round's; one ModelRetry runs once fails with the refusal.
func TestInfer_aModelRequestRunsAgainAsModelRetrySays(t *testing.T) {
	t.Parallel()
	refused := openaitest.Fail(http.StatusBadRequest, `{"error":{"code":"content_filter"}}`)
	for name, tc := range map[string]struct {
		retry    tacklr.Retry
		want     error
		requests int
	}{
		"by default": {retry: tacklr.Retry{Backoff: time.Millisecond}, requests: 2},
		"once":       {retry: tacklr.Retry{Attempts: 1}, want: model.ErrModelRefused, requests: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			model, provider := scripted(t, []openaitest.Chunk{refused}, []openaitest.Chunk{openaitest.Text("back")})
			h := harness(t, tacklr.AgentOptions{Model: model, ModelRetry: tc.retry, MaxWindowSize: 8192}, tacklr.Turn{ID: "retry"})
			st := prompt(t, h, tacklr.State{}, "go")

			round, _, _, err := h.Infer(t.Context(), st, newStream(t).out)

			if !errors.Is(err, tc.want) || len(provider.sent()) != tc.requests {
				t.Fatalf("infer %v after %d requests; want %v after %d", err, len(provider.sent()), tc.want, tc.requests)
			}
			if tc.want == nil && round.Result != "back" {
				t.Fatalf("round %+v; want the second reply's", round)
			}
		})
	}
}

// TestRetry_aCancelDuringABackoffEndsTheRun: a run whose context ends
// while it waits to run again ends with the context's error, after the
// one attempt.
func TestRetry_aCancelDuringABackoffEndsTheRun(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	attempts := 0

	err := tacklr.Retry{Attempts: 3, Backoff: time.Hour}.Run(ctx, func(context.Context) error {
		attempts++
		return tacklr.ErrNetwork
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
		if got := (tacklr.Retry{}).Wait(failed); got != want {
			t.Errorf("after %d failed attempts: wait %v; want %v", failed, got, want)
		}
	}
}
