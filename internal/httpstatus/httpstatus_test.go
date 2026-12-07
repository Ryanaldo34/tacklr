package httpstatus_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/httpstatus"
)

// TestRetryableIsATimeoutARateLimitOrAServerFailure: only those statuses
// may succeed when the same request goes again.
func TestRetryableIsATimeoutARateLimitOrAServerFailure(t *testing.T) {
	t.Parallel()
	got := map[int]bool{}
	for _, code := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusGatewayTimeout} {
		got[code] = httpstatus.Retryable(code)
	}

	require.Equal(t, map[int]bool{400: false, 401: false, 408: true, 429: true, 500: true, 504: true}, got)
}
