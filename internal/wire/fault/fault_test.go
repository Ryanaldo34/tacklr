package fault_test

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// TestRetryableStatusIsATimeoutARateLimitOrAServerFailure: only those
// statuses may succeed when the same request goes again.
func TestRetryableStatusIsATimeoutARateLimitOrAServerFailure(t *testing.T) {
	t.Parallel()
	got := map[int]bool{}
	for _, code := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusGatewayTimeout} {
		got[code] = fault.RetryableStatus(code)
	}

	require.Equal(t, map[int]bool{400: false, 401: false, 408: true, 429: true, 500: true, 504: true}, got)
}

// TestNamedNamesAnyExpiryAndKeepsOtherErrors: an expiry of a credential
// is an *Expired naming it; any other error stays as it is.
func TestNamedNamesAnyExpiryAndKeepsOtherErrors(t *testing.T) {
	t.Parallel()
	down := errors.New("host down")

	expired := fault.Named("drive", fmt.Errorf("host: %w", fault.ErrAuthExpired))

	require.Equal(t, &fault.Expired{Credentials: []string{"drive"}}, expired)
	require.ErrorIs(t, expired, fault.ErrAuthExpired)
	require.EqualError(t, expired, "credential expired: [drive]")
	require.Equal(t, down, fault.Named("drive", down))
}
