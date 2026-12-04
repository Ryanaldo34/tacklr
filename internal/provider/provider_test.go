package provider_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/provider"
	"github.com/ryanaldo34/tacklr/internal/testhttp"
	"github.com/ryanaldo34/tacklr/session"
)

// answer is a handler that answers status and body. A length longer than
// the body cuts the connection.
func answer(status int, body string, length int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if length > 0 {
			w.Header().Set("Content-Length", fmt.Sprint(length))
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

// classify is a status classifier that keeps the status and body.
func classify(status int, body []byte) error {
	return &provider.APIStatusError{Status: status, Body: string(body), Code: "code"}
}

// request is a request to srv, or to a closed server when gone.
func request(t *testing.T, h http.Handler, gone bool) provider.Request {
	t.Helper()
	srv := testhttp.New(t, h)
	if gone {
		srv.Close()
	}
	return provider.Request{Client: srv.Client(), URL: srv.URL, Body: []byte(`{}`), Classify: classify}
}

type event struct{ Type, Text string }

// stream runs r with a handler that sends each text event's text, ends at
// an end event and fails at a fail event, and returns every chunk.
func stream(ctx context.Context, r provider.Request) []tacklr.LLMResponseChunk {
	chunks := provider.NewChunks(ctx)
	provider.Stream(ctx, chunks, r, "summary", func(ev event) (bool, error) {
		switch ev.Type {
		case "end":
			return true, nil
		case "fail":
			return true, errors.New(ev.Text)
		}
		chunks.Send(tacklr.LLMResponseChunk{Content: ev.Text})
		return false, nil
	})
	var out []tacklr.LLMResponseChunk
	for c := range chunks.C {
		out = append(out, c)
	}
	return out
}

func TestStream_postsTheBodyAsJSONAndHandsEachDataPayloadToItsHandler(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("x", 1<<20)
	var method, contentType, key, body string
	r := request(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		method, contentType, key, body = r.Method, r.Header.Get("Content-Type"), r.Header.Get("X-Api-Key"), string(raw)
		_, _ = io.WriteString(w, "event: a\ndata: {\"text\":\"one\"}\n\n: comment\ndata:{\"text\":\""+long+"\"}\n\ndata: {\"type\":\"end\"}\ndata: {\"text\":\"after\"}\n")
	}), false)
	r.Header = http.Header{"X-Api-Key": {"key"}}

	chunks := stream(t.Context(), r)

	if len(chunks) != 2 || chunks[0].Content != "one" || chunks[1].Content != long {
		t.Errorf("got %d chunks, want the two text payloads up to the end", len(chunks))
	}
	if method != http.MethodPost || contentType != "application/json" || key != "key" || body != `{}` {
		t.Errorf("got %s %q key %q body %s, want a JSON POST with the key", method, contentType, key, body)
	}
}

// TestStream_eachFailureEndsTheStreamInOneErrorChunk: an HTTP error answer
// is the classifier's error of its status, even with its body cut; a
// provider that is gone, a stream that ends, is cut off or says [DONE]
// before its end are network errors the runtime retries; an event that is
// not JSON is malformed; a handler's error is the stream's.
func TestStream_eachFailureEndsTheStreamInOneErrorChunk(t *testing.T) {
	t.Parallel()
	text := "data: {\"text\":\"partial\"}\n"
	for name, tc := range map[string]struct {
		handler http.HandlerFunc
		gone    bool
		want    func(err error) bool
	}{
		"an error answer": {handler: answer(http.StatusTooManyRequests, "slow down", 0), want: func(err error) bool {
			return err.Error() == "provider HTTP 429 (code): slow down"
		}},
		"an error answer cut off": {handler: answer(http.StatusInternalServerError, `{"error":`, 100), want: func(err error) bool {
			api, ok := errors.AsType[*provider.APIStatusError](err)
			return ok && api.Status == http.StatusInternalServerError
		}},
		"a provider that is gone": {gone: true, handler: answer(http.StatusOK, "", 0), want: func(err error) bool { return errors.Is(err, tacklr.ErrNetwork) }},
		"a stream that stops early": {handler: answer(http.StatusOK, text, 0), want: func(err error) bool {
			return errors.Is(err, provider.ErrIncompleteStream) && errors.Is(err, tacklr.ErrNetwork)
		}},
		"done before the end": {handler: answer(http.StatusOK, text+"data: [DONE]\n", 0), want: func(err error) bool {
			return errors.Is(err, provider.ErrIncompleteStream) && errors.Is(err, tacklr.ErrNetwork)
		}},
		"a stream cut off": {handler: answer(http.StatusOK, text, 10_000), want: func(err error) bool {
			return errors.Is(err, provider.ErrIncompleteStream) && errors.Is(err, tacklr.ErrNetwork) && errors.Is(err, io.ErrUnexpectedEOF)
		}},
		"an event that is not JSON": {handler: answer(http.StatusOK, text+"data: {nope\n", 0), want: func(err error) bool { return errors.Is(err, provider.ErrMalformedStream) }},
		"a handler's error":         {handler: answer(http.StatusOK, text+`data: {"type":"fail","text":"refused"}`+"\n", 0), want: func(err error) bool { return err.Error() == "refused" }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := request(t, tc.handler, tc.gone)

			chunks := stream(t.Context(), r)

			last := chunks[len(chunks)-1]
			if last.Type != session.EventError || !last.IsComplete || !tc.want(last.Error) || len(chunks) > 2 {
				t.Errorf("chunks = %+v", chunks)
			}
		})
	}
}

func TestStream_aCallCancelledWhileItWaitsEndsTheStreamWithoutAFailure(t *testing.T) {
	t.Parallel()
	r := request(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "data: {\"text\":\"x\"}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}), false)
	ctx, cancel := context.WithCancel(t.Context())
	chunks := provider.NewChunks(ctx)
	provider.Stream(ctx, chunks, r, "", func(ev event) (bool, error) {
		cancel()
		return false, nil
	})

	_, failed := <-chunks.C

	if failed {
		t.Error("a cancelled stream sent a chunk, want it closed")
	}
}

// TestCount_isTheAnswersInputTokens: a count is the answer's input_tokens.
// An API without the endpoint fails with ErrCannotCount and names it;
// another error answer is the classifier's; a body that is not JSON, a
// body cut off, an API that is gone and a URL that does not parse fail.
func TestCount_isTheAnswersInputTokens(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		handler http.HandlerFunc
		gone    bool
		url     string
		want    func(n int, err error) bool
	}{
		"a count": {handler: answer(http.StatusOK, `{"input_tokens":42}`, 0), want: func(n int, err error) bool { return err == nil && n == 42 }},
		"an API without the endpoint": {handler: answer(http.StatusMethodNotAllowed, "", 0), want: func(_ int, err error) bool {
			_, ok := errors.AsType[*provider.APIStatusError](err)
			return ok && errors.Is(err, tacklr.ErrCannotCount) && strings.Contains(err.Error(), "http://127.0.0.1")
		}},
		"an error answer": {handler: answer(http.StatusBadRequest, "too long", 0), want: func(_ int, err error) bool {
			return err.Error() == "provider HTTP 400 (code): too long"
		}},
		"a body that is not JSON": {handler: answer(http.StatusOK, "nope", 0), want: func(_ int, err error) bool {
			return err != nil && strings.Contains(err.Error(), "decode token count")
		}},
		"a body cut off": {handler: answer(http.StatusOK, `{"input_tokens":`, 100), want: func(_ int, err error) bool {
			return errors.Is(err, tacklr.ErrNetwork) && errors.Is(err, io.ErrUnexpectedEOF)
		}},
		"an API that is gone": {gone: true, handler: answer(http.StatusOK, "", 0), want: func(_ int, err error) bool { return errors.Is(err, tacklr.ErrNetwork) }},
		"a URL that does not parse": {url: "http://bad\x7f", handler: answer(http.StatusOK, "", 0), want: func(_ int, err error) bool {
			return err != nil && !errors.Is(err, tacklr.ErrNetwork) && strings.Contains(err.Error(), "build provider request")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := request(t, tc.handler, tc.gone)
			if tc.url != "" {
				r.URL = tc.url
			}

			n, err := provider.Count(t.Context(), r)

			if !tc.want(n, err) {
				t.Errorf("count = %d %v", n, err)
			}
		})
	}
}

func TestReady_needsAKeyThenAModel(t *testing.T) {
	t.Parallel()

	noKey, noModel, ready := provider.Ready("", "m"), provider.Ready("k", ""), provider.Ready("k", "m")

	if !errors.Is(noKey, tacklr.ErrApiKeyNotSet) || !errors.Is(noModel, tacklr.ErrModelNotSet) || ready != nil {
		t.Errorf("no key = %v, no model = %v, ready = %v", noKey, noModel, ready)
	}
}

func TestChunks_sendGivesUpOnceTheContextEndsWhileNoOneReads(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	chunks := provider.NewChunks(ctx)
	for len(chunks.C) < cap(chunks.C) {
		chunks.Send(tacklr.LLMResponseChunk{})
	}
	cancel()

	sent := chunks.Send(tacklr.LLMResponseChunk{})

	if sent {
		t.Error("send to a full stream after its context ended = true, want false")
	}
}

func TestChunks_failEndsTheStreamWithACompleteErrorChunk(t *testing.T) {
	t.Parallel()
	chunks := provider.NewChunks(t.Context())
	failure := errors.New("boom")

	chunks.Fail(failure)

	got := <-chunks.C
	if got.Type != session.EventError || !got.IsComplete || got.Content != "boom" || !errors.Is(got.Error, failure) {
		t.Errorf("chunk = %+v, want a complete error chunk of the failure", got)
	}
}

func TestAPIStatusError_saysItsStatusCodeMessageAndClass(t *testing.T) {
	t.Parallel()
	for want, tc := range map[string]struct {
		err   *provider.APIStatusError
		class string
	}{
		"provider HTTP 401 (auth): bad key": {&provider.APIStatusError{Status: 401, Code: "auth", Body: " bad key\n"}, "provider_4xx"},
		"provider HTTP 500: down":           {&provider.APIStatusError{Status: 500, Body: "down"}, "provider_5xx"},
		"provider HTTP 200: no error body":  {&provider.APIStatusError{Status: 200}, "other"},
	} {
		err := tc.err
		got := err.Error()

		if got != want || err.ProviderHTTPStatus() != err.Status || err.ProviderErrorCode() != err.Code || err.ErrorClass() != tc.class {
			t.Errorf("error = %q (status %d, code %q, class %s), want %q of class %s", got, err.ProviderHTTPStatus(), err.ProviderErrorCode(), err.ErrorClass(), want, tc.class)
		}
	}
}

func TestRetryable_isATimeoutARateLimitOrAServerFailure(t *testing.T) {
	t.Parallel()
	for status, want := range map[int]bool{408: true, 429: true, 500: true, 529: true, 400: false, 401: false, 404: false} {
		if got := provider.Retryable(status); got != want {
			t.Errorf("Retryable(%d) = %v, want %v", status, got, want)
		}
	}
}
