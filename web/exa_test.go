package web

import (
	"strings"
	"testing"
)

// TestExa_rejectsARequestItCannotSend: a request with no query, no URLs or
// IDs, or both URLs and IDs fails before the client sends it.
func TestExa_rejectsARequestItCannotSend(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	_, noQuery := NewExa("k").Search(ctx, SearchRequest{})
	_, noURLs := NewExa("k").Contents(ctx, ContentsRequest{})
	_, urlsAndIDs := NewExa("k").Contents(ctx, ContentsRequest{URLs: []string{"https://a.com"}, IDs: []string{"id1"}})

	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"no query":       {noQuery, "query is required"},
		"no urls or ids": {noURLs, "urls or ids is required"},
		"urls and ids":   {urlsAndIDs, "not both"},
	} {
		if tc.err == nil || !strings.Contains(tc.err.Error(), tc.want) {
			t.Errorf("%s = %v, want %q", name, tc.err, tc.want)
		}
	}
}
