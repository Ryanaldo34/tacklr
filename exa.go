package tacklr

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr/internal/httpstatus"
	"github.com/ryanaldo34/tacklr/internal/rest"
	"github.com/ryanaldo34/tacklr/model"
)

const (
	exaBaseURL = "https://api.exa.ai"
	exaTimeout = 45 * time.Second
)

// Exa is the client of Exa’s Search and Contents APIs that an agent host's
// web_search and web_fetch call, in the agent host: its key never leaves
// the agent host. NewExa sets its fields.
type Exa struct {
	APIKey     string
	BaseURL    string
	HTTPClient *http.Client
}

// NewExa builds a client for the given API key.
func NewExa(apiKey string) *Exa {
	return &Exa{
		APIKey:     apiKey,
		BaseURL:    exaBaseURL,
		HTTPClient: &http.Client{Timeout: exaTimeout},
	}
}

// search performs POST /search.
func (c *Exa) search(ctx context.Context, req exaSearchRequest) (*exaSearchResponse, error) {
	var out exaSearchResponse
	return &out, c.post(ctx, "search", req, &out)
}

// contents performs POST /contents for known URLs.
func (c *Exa) contents(ctx context.Context, req exaContentsRequest) (*exaContentsResponse, error) {
	var out exaContentsResponse
	return &out, c.post(ctx, "contents", req, &out)
}

// post sends req to op and decodes the answer into out. A 4xx answer
// other than a refused key is a Correction the model can fix; a
// network failure and a retryable status (httpstatus.Retryable) are
// ErrNetwork; any other failure, such as a refused API key or an
// answer that does not decode, is ErrFailed.
func (c *Exa) post(ctx context.Context, op string, req, out any) error {
	api := rest.Client{
		Base:   strings.TrimRight(c.BaseURL, "/") + "/",
		HTTP:   c.HTTPClient,
		Header: http.Header{"X-Api-Key": {c.APIKey}, "Accept": {"application/json"}},
		MapError: func(e *rest.Error) error {
			failed := fmt.Errorf("exa %s: %w: %s", op, e, cmp.Or(strings.TrimSpace(string(e.Body)), http.StatusText(e.Code)))
			switch {
			case httpstatus.Retryable(e.Code):
				return model.Network(fmt.Errorf("the search provider failed: %w", failed))
			case e.Code/100 == 4 && e.Code != http.StatusUnauthorized && e.Code != http.StatusForbidden:
				return Correction(failed, "the search provider rejected that request. Simplify the query or drop include_domains and retry")
			}
			return fmt.Errorf("the search provider failed: %w", errors.Join(ErrFailed, failed))
		},
	}
	err := api.Call(ctx, http.MethodPost, op, nil, req, out)
	if _, sent := errors.AsType[*url.Error](err); sent {
		return model.Network(fmt.Errorf("exa %s: the search provider failed: %w", op, err))
	}
	if _, replied := errors.AsType[*rest.Error](err); err == nil || replied {
		return err
	}
	return fmt.Errorf("exa %s: the search provider failed: %w", op, errors.Join(ErrFailed, err))
}

// exaSearchRequest is the part of POST /search the tools send, in Exa's
// camelCase wire names.
type exaSearchRequest struct {
	Query          string              `json:"query"`
	Type           string              `json:"type,omitempty"`
	NumResults     int                 `json:"numResults,omitempty"`
	IncludeDomains []string            `json:"includeDomains,omitempty"`
	Contents       *exaContentsOptions `json:"contents,omitempty"`
}

// exaContentsOptions is what a search extracts from each result.
type exaContentsOptions struct {
	Highlights bool `json:"highlights,omitempty"`
}

// exaHighlights steers highlight extraction.
type exaHighlights struct {
	Query string `json:"query,omitempty"`
}

// exaTextOptions steers full-page text extraction.
type exaTextOptions struct {
	MaxCharacters int    `json:"maxCharacters,omitempty"`
	Verbosity     string `json:"verbosity,omitempty"`
}

// exaSearchResponse is the answer to POST /search.
type exaSearchResponse struct {
	Results []exaResult `json:"results"`
	Output  exaOutput   `json:"output"`
}

// exaResult is one hit from Exa.
type exaResult struct {
	Title         string   `json:"title"`
	URL           string   `json:"url"`
	PublishedDate string   `json:"publishedDate,omitempty"`
	Author        string   `json:"author,omitempty"`
	Text          string   `json:"text,omitempty"`
	Highlights    []string `json:"highlights,omitempty"`
}

// exaOutput is Exa's synthesized answer: a string or a JSON object.
type exaOutput struct {
	Content json.RawMessage `json:"content,omitempty"`
}

// exaContentsRequest is POST /contents for known URLs.
type exaContentsRequest struct {
	URLs       []string       `json:"urls"`
	Text       exaTextOptions `json:"text"`
	Highlights *exaHighlights `json:"highlights,omitempty"`
}

// exaContentsResponse is the answer to POST /contents.
type exaContentsResponse struct {
	Results  []exaResult    `json:"results"`
	Statuses []exaURLStatus `json:"statuses,omitempty"`
}

// exaURLStatus is one URL's outcome: Status is success or error.
type exaURLStatus struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Error  struct {
		Tag string `json:"tag,omitempty"`
	} `json:"error"`
}
