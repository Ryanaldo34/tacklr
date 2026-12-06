package tacklr_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/testkit"
)

// TestInfer_aModelRequestRunsAgainAsModelRetrySays: a request the model
// refused runs again after a backoff by default, and the reply of the next
// is the round's; one ModelRetry runs once fails with the refusal; a
// cancel during the backoff ends the request with the cancel.
func TestInfer_aModelRequestRunsAgainAsModelRetrySays(t *testing.T) {
	t.Parallel()
	refused := testkit.Fail(http.StatusBadRequest, `{"error":{"code":"content_filter"}}`)
	for name, tc := range map[string]struct {
		retry    tacklr.Retry
		cancel   bool
		want     error
		requests int
	}{
		"by default":                {retry: tacklr.Retry{Backoff: time.Millisecond}, requests: 2},
		"once":                      {retry: tacklr.Retry{Attempts: 1}, want: tacklr.ErrModelRefused, requests: 1},
		"a cancel during a backoff": {retry: tacklr.Retry{Backoff: time.Hour}, cancel: true, want: context.Canceled, requests: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			model, provider := scripted(t, []testkit.Chunk{refused}, []testkit.Chunk{testkit.Text("back")})
			h := newHarness(t, "retry", tacklr.AgentOptions{Model: model, ModelRetry: tc.retry, MaxWindowSize: 8192})
			prompt(t, h, "go")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancel {
				go func() {
					for len(provider.sent()) == 0 {
						time.Sleep(time.Millisecond)
					}
					cancel()
				}()
			}

			// Act
			round, err := h.Infer(ctx, newStream(t).out)

			// Assert
			if !errors.Is(err, tc.want) || len(provider.sent()) != tc.requests {
				t.Fatalf("infer %v after %d requests; want %v after %d", err, len(provider.sent()), tc.want, tc.requests)
			}
			if tc.want == nil && round.Result != "back" {
				t.Fatalf("round %+v; want the second reply's", round)
			}
		})
	}
}
