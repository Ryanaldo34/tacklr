package vfs_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs"
)

// TestStatusErr_turnsAPIRepliesIntoVFSErrors: the statuses every API
// shares map to the vfs error a caller can act on, keeping a 403's
// message, and any other status is the reply itself.
func TestStatusErr_turnsAPIRepliesIntoVFSErrors(t *testing.T) {
	t.Parallel()
	reply := errors.New("DLP blocked")
	for name, c := range map[string]struct {
		status int
		want   error
	}{
		"a 401 is expired":            {http.StatusUnauthorized, vfs.ErrAuthExpired},
		"a 403 is denied":             {http.StatusForbidden, vfs.ErrPermission},
		"a 404 is not found":          {http.StatusNotFound, vfs.ErrNotExist},
		"a 409 exists":                {http.StatusConflict, vfs.ErrExist},
		"another status is the reply": {http.StatusTooManyRequests, reply},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := vfs.StatusErr(c.status, reply)

			if !errors.Is(got, c.want) || c.status == http.StatusForbidden && !strings.Contains(got.Error(), "DLP blocked") {
				t.Fatalf("StatusErr(%d) = %v, want %v", c.status, got, c.want)
			}
		})
	}
}
