// Package provider holds what the model clients share and no provider's
// rules: the token count request, the streamed request and its server-sent
// event loop, the stream of response chunks, the error of an HTTP failure,
// and the telemetry of a failure.
package provider

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

var (
	// ErrIncompleteStream is a stream that closed before its terminal event.
	ErrIncompleteStream = errors.New("incomplete provider stream")
	// ErrMalformedStream is a stream event that is not valid JSON.
	ErrMalformedStream = errors.New("malformed provider stream")
)

// APIStatusError is an HTTP error answer from a model API. Find it in a
// wrapped chain with errors.As.
type APIStatusError struct {
	Status int
	Body   string
	Code   string
}

func (e *APIStatusError) Error() string {
	msg := strings.TrimSpace(e.Body)
	if msg == "" {
		msg = "no error body"
	}
	if e.Code != "" {
		return fmt.Sprintf("provider HTTP %d (%s): %s", e.Status, e.Code, msg)
	}
	return fmt.Sprintf("provider HTTP %d: %s", e.Status, msg)
}

// ProviderHTTPStatus implements telemetry.ProviderStatus.
func (e *APIStatusError) ProviderHTTPStatus() int { return e.Status }

// ProviderErrorCode implements telemetry.ProviderStatus.
func (e *APIStatusError) ProviderErrorCode() string { return e.Code }

// ErrorClass implements telemetry.ClassedError: provider_4xx or
// provider_5xx by its status.
func (e *APIStatusError) ErrorClass() string {
	switch {
	case e.Status >= 500:
		return "provider_5xx"
	case e.Status >= 400:
		return "provider_4xx"
	}
	return telemetry.ErrorClassOther
}

// Retryable reports a status the durable runtime retries: a timeout, a
// rate limit, or a server failure.
func Retryable(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500
}

// Request is one POST of a model API: Body goes as JSON to URL with
// Header. Classify is the error of an answer that is not HTTP 200, from its
// status and its body.
type Request struct {
	Client   *http.Client
	URL      string
	Header   http.Header
	Body     []byte
	Classify func(status int, body []byte) error
}

// Ready is the error of a model client that has no API key or no model.
func Ready(apiKey, model string) error {
	if apiKey == "" {
		return tacklr.ErrApiKeyNotSet
	}
	if model == "" {
		return tacklr.ErrModelNotSet
	}
	return nil
}

// post sends r and returns the answer when it is HTTP 200, else the
// Classify error of its status and body. A transport failure wraps
// tacklr.ErrNetwork. The caller closes the answer's body.
func (r Request) post(ctx context.Context) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.URL, bytes.NewReader(r.Body))
	if err != nil {
		return nil, fmt.Errorf("build provider request: %w", err)
	}
	for k, v := range r.Header {
		req.Header[k] = v
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.Client.Do(req)
	if err != nil {
		return nil, tacklr.Network(fmt.Errorf("provider request failed: %w", err))
	}
	if resp.StatusCode == http.StatusOK {
		return resp, nil
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return nil, r.Classify(resp.StatusCode, body)
}

// Count is the input_tokens of the answer to r, a token count request. An
// API without the endpoint (HTTP 404, 405 or 501) fails with
// tacklr.ErrCannotCount, so the harness sizes requests from the usage the
// API reports. A body cut off is tacklr.ErrNetwork.
func Count(ctx context.Context, r Request) (int, error) {
	resp, err := r.post(ctx)
	if api, ok := errors.AsType[*APIStatusError](err); ok {
		switch api.Status {
		case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
			return 0, fmt.Errorf("%s has no token count endpoint: %w: %w", r.URL, tacklr.ErrCannotCount, err)
		}
	}
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, tacklr.Network(fmt.Errorf("read token count: %w", err))
	}
	var count struct {
		InputTokens int `json:"input_tokens"`
	}
	if err := json.Unmarshal(raw, &count); err != nil {
		return 0, fmt.Errorf("decode token count: %w", err)
	}
	return count.InputTokens, nil
}

// Stream sends r on its own goroutine and gives handle each event of the
// server-sent event stream that answers it, decoded from JSON as E, then
// closes chunks. handle is true when its event ended the stream, and its
// error ends the stream. Every failure is the stream's last chunk and a
// provider.failed log with summary, a short form of the request's input:
// the request's error, an event that is not JSON (ErrMalformedStream), or
// a stream that ends, cut off or with [DONE], before handle ended it
// (ErrIncompleteStream, a tacklr.ErrNetwork the runtime retries). A stream
// whose context ended stops without a failure.
func Stream[E any](ctx context.Context, chunks Chunks, r Request, summary string, handle func(E) (bool, error)) {
	go func() {
		defer close(chunks.C)
		err := read(ctx, r, handle)
		if err == nil || ctx.Err() != nil {
			return
		}
		emitFailed(ctx, err, summary)
		chunks.Fail(err)
	}()
}

func read[E any](ctx context.Context, r Request, handle func(E) (bool, error)) error {
	resp, err := r.post(ctx)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data:")
		if data = strings.TrimPrefix(data, " "); !ok {
			continue
		}
		if data == "[DONE]" {
			break
		}
		var ev E
		if err := json.Unmarshal([]byte(data), &ev); err != nil {
			return fmt.Errorf("%w: %w", ErrMalformedStream, err)
		}
		if done, err := handle(ev); done || err != nil {
			return err
		}
	}
	if err := sc.Err(); err != nil {
		return tacklr.Network(fmt.Errorf("%w: %w", ErrIncompleteStream, err))
	}
	return tacklr.Network(ErrIncompleteStream)
}

// Chunks is a stream of response chunks that stops sending once its
// context ends, so a client goroutine never blocks on a reader that left.
type Chunks struct {
	ctx context.Context
	C   chan tacklr.LLMResponseChunk
}

// NewChunks is a stream for one request on ctx.
func NewChunks(ctx context.Context) Chunks {
	return Chunks{ctx: ctx, C: make(chan tacklr.LLMResponseChunk, 10)}
}

// Send delivers chunk, or gives up when the context ends while the
// reader does not take it. It is false when it gave up.
func (c Chunks) Send(chunk tacklr.LLMResponseChunk) bool {
	select {
	case <-c.ctx.Done():
		return false
	case c.C <- chunk:
		return true
	}
}

// Fail ends the stream with err.
func (c Chunks) Fail(err error) {
	c.Send(tacklr.LLMResponseChunk{Type: session.EventError, Content: err.Error(), Error: err, IsComplete: true})
}

// emitFailed records a failed model request as a span-correlated log
// event. summary is a short form of the request's input for diagnosis.
func emitFailed(ctx context.Context, err error, summary string) {
	attrs := []attribute.KeyValue{
		attribute.String(telemetry.EventAttrInputItems, summary),
		attribute.String(telemetry.AttrErrorType, telemetry.ErrorType(err)),
	}
	if api, ok := errors.AsType[*APIStatusError](err); ok {
		attrs = append(attrs, attribute.Int(telemetry.AttrHTTPStatus, api.Status))
		if api.Code != "" {
			attrs = append(attrs, attribute.String(telemetry.AttrErrorCode, api.Code))
		}
	}
	telemetry.EmitEventSeverity(ctx, telemetry.EventProviderFailed, log.SeverityError, attrs...)
}
