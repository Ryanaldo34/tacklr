// Package rest calls JSON REST APIs (Google Drive, Docs and Sheets,
// Microsoft Graph, Exa) over net/http and encoding/json. It links no vendor
// SDK.
package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/internal/telemetry"
)

// Client calls one API. Base is the API root and ends in "/"; relative
// paths resolve against it. HTTP and MapError are required.
type Client struct {
	Base string
	HTTP *http.Client
	// Header is sent with every request, such as an API key.
	Header http.Header
	// Token is the bearer token a request sends; nil sends none. An error
	// getting it ends the call before anything is sent. A token the API
	// refuses with 401 goes to Refresh, required with Token, and the
	// request goes once more with the new one; an error refreshing it ends
	// the call.
	Token   func(ctx context.Context) (string, error)
	Refresh func(ctx context.Context, stale string) error
	// MapError is the error a call returns for a non-2xx reply.
	MapError func(*Error) error
}

// Error is a non-2xx reply: the HTTP status, the API's error message
// (Google and Graph both send {"error": {"message": "..."}}), and the
// reply's body as far as it was read, up to maxErrorBody.
type Error struct {
	Code    int
	Message string
	Body    []byte
}

func (e *Error) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("HTTP %d", e.Code)
	}
	return fmt.Sprintf("HTTP %d: %s", e.Code, e.Message)
}

// Call sends in as JSON (nil: no body) and decodes the reply into out (nil:
// the reply is dropped). path is relative to Base, or an absolute URL under
// Base (a page link the API returned).
func (c Client) Call(ctx context.Context, method, path string, q url.Values, in, out any) error {
	var body []byte
	if in != nil {
		body = Encode(in)
	}
	return c.Send(ctx, method, path, q, "application/json", body, out)
}

// Send sends body as is with contentType (nil: no body) and decodes the
// reply into out (nil: the reply is dropped).
func (c Client) Send(ctx context.Context, method, path string, q url.Values, contentType string, body []byte, out any) error {
	res, err := c.send(ctx, method, path, q, body, contentType, nil)
	if err != nil {
		return err
	}
	return decode(res, out)
}

// Media opens the reply body of a GET, with header (a Range) added. The
// caller closes the body.
func (c Client) Media(ctx context.Context, path string, q url.Values, header http.Header) (*http.Response, error) {
	return c.send(ctx, http.MethodGet, path, q, nil, "", header)
}

// maxErrorBody is the most of an error reply's body a call reads.
const maxErrorBody = 64 << 10

// The span of a call, its attributes, and the event of a call that
// failed, with its path and error.
const (
	attrMethod    = "http.request.method"
	attrHost      = "server.address"
	eventFailed   = "http.failed"
	eventAttrPath = "url.path"
)

// send makes the request and returns the reply when it is 2xx, else the
// MapError of its *Error. A 401 refreshes the token and sends the request
// once more. The call is one CLIENT span named by its method, in the trace
// of ctx, with the API's host.
func (c Client) send(ctx context.Context, method, path string, q url.Values, body []byte, contentType string, header http.Header) (res *http.Response, err error) {
	ctx, span := telemetry.Tracer().Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String(attrMethod, method)))
	status := 0
	defer func() {
		if err != nil {
			errorType := telemetry.ErrorClassOther
			if status != 0 {
				errorType = strconv.Itoa(status)
			}
			span.SetAttributes(attribute.String(telemetry.AttrErrorType, errorType))
			span.SetStatus(codes.Error, errorType)
			telemetry.EmitEventSeverity(ctx, eventFailed, log.SeverityWarn, attribute.String(eventAttrPath, path), attribute.String(telemetry.EventAttrError, err.Error()))
		}
		span.End()
	}()
	u, err := c.resolve(path)
	if err != nil {
		return nil, err
	}
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, r)
	if err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.String(attrHost, req.URL.Host))
	maps.Copy(req.Header, c.Header)
	maps.Copy(req.Header, header)
	if body != nil {
		req.Header.Set("Content-Type", contentType)
	}
	for sent := false; ; sent = true {
		token := ""
		if c.Token != nil {
			if token, err = c.Token(ctx); err != nil {
				return nil, err
			}
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if res, err = c.HTTP.Do(req); err != nil {
			return nil, err
		}
		status = res.StatusCode
		span.SetAttributes(attribute.Int(telemetry.AttrHTTPStatus, status))
		if sent || c.Token == nil || res.StatusCode != http.StatusUnauthorized {
			break
		}
		_ = res.Body.Close()
		if err := c.Refresh(ctx, token); err != nil {
			return nil, err
		}
		if req.GetBody != nil {
			req.Body, _ = req.GetBody()
		}
	}
	if res.StatusCode/100 == 2 {
		return res, nil
	}
	defer res.Body.Close()
	var reply struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	b, _ := io.ReadAll(io.LimitReader(res.Body, maxErrorBody))
	_ = json.Unmarshal(b, &reply)
	return nil, c.MapError(&Error{Code: res.StatusCode, Message: reply.Error.Message, Body: b})
}

// resolve is path's URL. An absolute URL must be under Base, so the bearer
// token never goes to another host.
func (c Client) resolve(path string) (string, error) {
	if !strings.Contains(path, "://") {
		return c.Base + strings.TrimPrefix(path, "/"), nil
	}
	if !strings.HasPrefix(path, c.Base) {
		return "", fmt.Errorf("rest: %s is not under %s", path, c.Base)
	}
	return path, nil
}

// Encode is v as JSON. The wire types hold only strings, finite numbers,
// bools and containers of them, which always encode.
func Encode(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

func decode(res *http.Response, out any) error {
	defer res.Body.Close()
	if out == nil {
		_, err := io.Copy(io.Discard, res.Body)
		return err
	}
	return json.NewDecoder(res.Body).Decode(out)
}
