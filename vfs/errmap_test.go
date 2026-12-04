package vfs

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/rest"
)

// TestReplyErr_turnsAPIRepliesIntoVFSErrors: the statuses every API shares
// map to the vfs error a caller can act on, keeping a 403's message, and
// any other status is the reply itself. Drive adds ErrTooLarge for an
// export over its size limit and Graph ErrExist for a 409; their other
// replies map as every API's do.
func TestReplyErr_turnsAPIRepliesIntoVFSErrors(t *testing.T) {
	t.Parallel()
	tooMany := &rest.Error{Code: http.StatusTooManyRequests, Message: "slow down"}
	for name, c := range map[string]struct {
		mapErr func(*rest.Error) error
		reply  *rest.Error
		want   error
		text   string
	}{
		"a 401 is expired":                    {replyErr, &rest.Error{Code: http.StatusUnauthorized}, ErrAuthExpired, ""},
		"a 404 is not found":                  {replyErr, &rest.Error{Code: http.StatusNotFound}, ErrNotExist, ""},
		"a 403 is denied":                     {replyErr, &rest.Error{Code: http.StatusForbidden}, ErrPermission, ""},
		"a 403 with a message is denied":      {replyErr, &rest.Error{Code: http.StatusForbidden, Message: "DLP blocked"}, ErrPermission, "DLP blocked"},
		"another status is the reply":         {replyErr, tooMany, tooMany, ""},
		"a refused Drive export is too large": {driveReplyErr, &rest.Error{Code: http.StatusForbidden, Message: "exportSizeLimitExceeded"}, ErrTooLarge, ""},
		"a bad Drive export is too large":     {driveReplyErr, &rest.Error{Code: http.StatusBadRequest, Message: "export size too large"}, ErrTooLarge, ""},
		"another Drive reply maps as any":     {driveReplyErr, &rest.Error{Code: http.StatusForbidden, Message: "DLP blocked"}, ErrPermission, "DLP blocked"},
		"a Graph conflict exists":             {graphReplyErr, &rest.Error{Code: http.StatusConflict}, ErrExist, ""},
		"another Graph reply maps as any":     {graphReplyErr, &rest.Error{Code: http.StatusNotFound}, ErrNotExist, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := c.mapErr(c.reply)

			if !errors.Is(got, c.want) || !strings.Contains(got.Error(), c.text) {
				t.Fatalf("%v = %v, want %v with %q", c.reply, got, c.want, c.text)
			}
		})
	}
}
