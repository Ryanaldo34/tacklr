// Package provider holds what the model clients share and no provider's
// rules: the token count request, the streamed request and its server-sent
// event loop, the error of an HTTP failure, and the telemetry of a failure.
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

	"github.com/ryanaldo34/tacklr/internal/httpstatus"
	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/telemetry"
)

var (
	// ErrAPIKeyNotSet and ErrModelNotSet are a request of a client that
	// has no API key or no model id.
	ErrAPIKeyNotSet = errors.New("api key not set")
	ErrModelNotSet  = errors.New("model not set")
	// ErrUnknownModel is the MaxContextWindow error of a model id whose
	// window the client does not know.
	ErrUnknownModel = errors.New("unknown model")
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

// Is reports a status the engine retries as fault.ErrNetwork: a
// timeout, a rate limit, or a server failure.
func (e *APIStatusError) Is(target error) bool {
	return target == fault.ErrNetwork && httpstatus.Retryable(e.Status)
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

// NewClient is client with its requests carrying their trace context (W3C
// traceparent), so a gateway before the provider continues the turn's
// trace. A nil client is http.DefaultClient's settings.
func NewClient(client *http.Client) *http.Client {
	c := http.Client{}
	if client != nil {
		c = *client
	}
	c.Transport = telemetry.Transport(c.Transport)
	return &c
}

// UnknownModel is the MaxContextWindow error of a model id whose window
// the client does not know.
func UnknownModel(model string) error {
	return fmt.Errorf("max context window: unknown model %q: %w", model, ErrUnknownModel)
}

// Ready is the error of a model client that has no API key or no model.
func Ready(apiKey, model string) error {
	if apiKey == "" {
		return ErrAPIKeyNotSet
	}
	if model == "" {
		return ErrModelNotSet
	}
	return nil
}

// post sends r and returns the answer when it is HTTP 200, else the
// Classify error of its status and body. A transport failure wraps
// fault.ErrNetwork. The caller closes the answer's body.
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
		return nil, fault.Network(fmt.Errorf("provider request failed: %w", err))
	}
	if resp.StatusCode == http.StatusOK {
		return resp, nil
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, httpstatus.MaxErrorBody))
	return nil, r.Classify(resp.StatusCode, body)
}

// Count is the input_tokens of the answer to r, a token count request. An
// API without the endpoint (HTTP 404, 405 or 501) fails with
// model.ErrCannotCount, so the harness sizes requests from the usage the
// API reports. A body cut off is fault.ErrNetwork.
func Count(ctx context.Context, r Request) (int, error) {
	resp, err := r.post(ctx)
	if api, ok := errors.AsType[*APIStatusError](err); ok {
		switch api.Status {
		case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
			return 0, fmt.Errorf("%s has no token count endpoint (%s): %w", r.URL, err.Error(), model.ErrCannotCount)
		}
	}
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, fault.Network(fmt.Errorf("read token count: %w", err))
	}
	var count struct {
		InputTokens int `json:"input_tokens"`
	}
	if err := json.Unmarshal(raw, &count); err != nil {
		return 0, fmt.Errorf("decode token count: %w", err)
	}
	return count.InputTokens, nil
}

// Stream sends r and gives handle each event of the server-sent event
// stream that answers it, decoded from JSON as E, until handle ends it:
// handle is true when its event ended the stream, and its error is the
// stream's. Stream returns once the stream ended. Its error is the
// request's, an event that is not JSON (ErrMalformedStream), a stream that
// ends, cut off or with [DONE], before handle ended it
// (ErrIncompleteStream, a fault.ErrNetwork the runtime retries), or ctx's
// when it ended first.
func Stream[E any](ctx context.Context, r Request, handle func(E) (bool, error)) error {
	err := read(ctx, r, handle)
	if err != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return err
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
		return fault.Network(fmt.Errorf("%w: %w", ErrIncompleteStream, err))
	}
	return fault.Network(ErrIncompleteStream)
}
