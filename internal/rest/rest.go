// Package rest calls JSON REST APIs (Google Drive, Docs and Sheets,
// Microsoft Graph, Exa) over net/http and encoding/json, and owns which
// HTTP statuses are worth retrying. It links no vendor SDK.
package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// Client calls one API. Base is the API root and ends in "/"; relative
// paths resolve against it. HTTP and MapError are required.
type Client struct {
	Base string
	HTTP *http.Client
	// Header is sent with every request, such as an API key.
	Header http.Header
	// Token is the bearer token a request sends; nil sends none. Its error
	// ends the call before anything is sent.
	Token func(ctx context.Context) (string, error)
	// Refresh replaces stale, a token the API refused with 401, and is
	// required with Token. The request then goes once more with the new
	// token. Its error ends the call.
	Refresh func(ctx context.Context, stale string) error
	// MapError is the error a call returns for a non-2xx reply.
	MapError func(*Error) error
}

// Retryable reports a status that clears on its own, so the same request
// may succeed later: a timeout, a rate limit, or a server or gateway
// failure.
func Retryable(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500
}

// MaxErrorBody is the most of an error reply's body a client reads.
const MaxErrorBody = 64 << 10

// Error is a non-2xx reply: the HTTP status, the API's error message
// (Google and Graph both send {"error": {"message": "..."}}), and the
// reply's body as far as it was read, up to MaxErrorBody.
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

// send makes the request and returns the reply when it is 2xx, else the
// MapError of its *Error. A 401 refreshes the token and sends the request
// once more.
func (c Client) send(ctx context.Context, method, path string, q url.Values, body []byte, contentType string, header http.Header) (*http.Response, error) {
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
	for _, h := range []http.Header{c.Header, header} {
		for k, v := range h {
			req.Header[k] = v
		}
	}
	if body != nil {
		req.Header.Set("Content-Type", contentType)
	}
	var res *http.Response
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
	b, _ := io.ReadAll(io.LimitReader(res.Body, MaxErrorBody))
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
