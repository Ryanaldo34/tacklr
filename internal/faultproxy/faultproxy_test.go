package faultproxy_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"syscall"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/faultproxy"
)

// TestProxy_appliesTheFirstRuleThatMatchesEachRequest: with no rule the
// proxy forwards; ordered Once rules answer one request each, in order,
// before the request forwards; a rule resets the requests it matches and
// forwards the others.
func TestProxy_appliesTheFirstRuleThatMatchesEachRequest(t *testing.T) {
	t.Parallel()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(w, r.Body)
		_, _ = io.WriteString(w, "-backend")
	}))
	t.Cleanup(backend.Close)
	target, err := url.Parse(backend.URL)
	if err != nil {
		t.Fatal(err)
	}
	p := faultproxy.Start(t, target)
	post := func(ctx context.Context, path, body string) (string, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.URL()+path, strings.NewReader(body))
		if err != nil {
			return "", err
		}
		req.Close = true
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return "", err
		}
		defer res.Body.Close()
		got, err := io.ReadAll(res.Body)
		return res.Status + " " + string(got), err
	}
	onlyFault := func(r *http.Request) bool {
		b, _ := io.ReadAll(r.Body)
		return string(b) == "fault"
	}

	forwarded, forwardErr := post(t.Context(), "/", "plain")
	p.Set(
		faultproxy.Rule{Match: onlyFault, Fault: faultproxy.Answer(http.StatusTeapot, "first"), Once: true},
		faultproxy.Rule{Match: onlyFault, Fault: faultproxy.Answer(http.StatusAccepted, "second"), Once: true},
	)
	answered, answerErr := post(t.Context(), "/", "fault")
	second, secondErr := post(t.Context(), "/", "fault")
	afterOnce, afterOnceErr := post(t.Context(), "/", "fault")
	p.Set(faultproxy.Rule{Match: onlyFault, Fault: faultproxy.Reset()})
	unmatched, unmatchedErr := post(t.Context(), "/", "other")
	_, resetErr := post(t.Context(), "/", "fault")
	p.Set()
	cleared, clearedErr := post(t.Context(), "/", "back")

	for name, tc := range map[string]struct {
		got, want string
		err       error
	}{
		"no rule":              {forwarded, "200 OK plain-backend", forwardErr},
		"the first Once rule":  {answered, "418 I'm a teapot first", answerErr},
		"the second Once rule": {second, "202 Accepted second", secondErr},
		"after the Once rules": {afterOnce, "200 OK fault-backend", afterOnceErr},
		"an unmatched rule":    {unmatched, "200 OK other-backend", unmatchedErr},
		"a cleared rule":       {cleared, "200 OK back-backend", clearedErr},
	} {
		if tc.got != tc.want || tc.err != nil {
			t.Errorf("%s = %q %v, want %q", name, tc.got, tc.err, tc.want)
		}
	}
	if !errors.Is(resetErr, syscall.ECONNRESET) {
		t.Errorf("reset request = %v, want connection reset", resetErr)
	}
}
