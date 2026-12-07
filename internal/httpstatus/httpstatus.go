// Package httpstatus owns which HTTP statuses are worth retrying, and how
// much of an error reply's body is read, for every client that talks
// HTTP.
package httpstatus

import "net/http"

// Retryable reports a status that clears on its own, so the same request
// may succeed later: a timeout, a rate limit, or a server or gateway
// failure.
func Retryable(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500
}

// MaxErrorBody is the most of an error reply's body a client reads.
const MaxErrorBody = 64 << 10
