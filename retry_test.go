package tacklr_test

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/internal/harness"
	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// TestInfer_aModelRequestRunsAgainAsModelRetrySays: a request the model
// refused runs again after a backoff by default, and the reply of the next
// is the round's; one ModelRetry runs once fails with the refusal.
func TestInfer_aModelRequestRunsAgainAsModelRetrySays(t *testing.T) {
	t.Parallel()
	refused := openaitest.Fail(http.StatusBadRequest, `{"error":{"code":"content_filter"}}`)
	for name, tc := range map[string]struct {
		retry    fault.Retry
		want     error
		requests int
	}{
		"by default": {retry: fault.Retry{Backoff: time.Millisecond}, requests: 2},
		"once":       {retry: fault.Retry{Attempts: 1}, want: model.ErrModelRefused, requests: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			model, provider := scripted(t, []openaitest.Chunk{refused}, []openaitest.Chunk{openaitest.Text("back")})
			h := linked(t, agent{profile: profile{Model: model, Window: 8192, Retry: tc.retry}}, harness.Turn{ID: "retry"})
			st := prompt(t, h, harness.State{}, "go")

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
