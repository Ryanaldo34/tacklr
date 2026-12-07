// Package httprange is the HTTP Range handling the vfs SDK adapters share:
// n bytes (n > 0) from off.
package httprange

import (
	"fmt"
	"io"
	"net/http"
)

// Header is the HTTP Range value for n bytes from off.
func Header(off, n int64) string {
	return fmt.Sprintf("bytes=%d-%d", off, off+n-1)
}

// Body returns resp's body, which must be the range asked for.
func Body(resp *http.Response, off, n int64) (io.ReadCloser, error) {
	if resp.StatusCode != http.StatusPartialContent {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("vfs: range %s answered with HTTP %d", Header(off, n), resp.StatusCode)
	}
	return resp.Body, nil
}
