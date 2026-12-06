package web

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

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/rest"
	"github.com/ryanaldo34/tacklr/model"
)

const (
	defaultBaseURL = "https://api.exa.ai"
	defaultTimeout = 45 * time.Second
	maxErrorBody   = 512
)

// Exa calls Exa’s Search and Contents APIs. NewExa sets its fields.
type Exa struct {
	APIKey     string
	BaseURL    string
	HTTPClient *http.Client
}

// NewExa builds a client for the given API key.
func NewExa(apiKey string) *Exa {
	return &Exa{
		APIKey:     strings.TrimSpace(apiKey),
		BaseURL:    defaultBaseURL,
		HTTPClient: &http.Client{Timeout: defaultTimeout},
	}
}

// Search performs POST /search.
func (c *Exa) Search(ctx context.Context, req SearchRequest) (*SearchResponse, error) {
	var out SearchResponse
	return &out, c.post(ctx, "search", req, &out)
}

// Contents performs POST /contents for known URLs.
func (c *Exa) Contents(ctx context.Context, req ContentsRequest) (*ContentsResponse, error) {
	var out ContentsResponse
	return &out, c.post(ctx, "contents", req, &out)
}

// post sends req to op and decodes the answer into out. A 4xx answer
// other than a refused key or a rate limit is a tacklr.Correction the
// model can fix; a network failure and a retryable status
// (rest.Retryable) are tacklr.ErrNetwork; any other failure, such as a
// refused API key or an answer that does not decode, is tacklr.ErrFailed.
func (c *Exa) post(ctx context.Context, op string, req, out any) error {
	if c.APIKey == "" {
		return fmt.Errorf("exa: API key is required")
	}
	api := rest.Client{
		Base:     strings.TrimRight(c.BaseURL, "/") + "/",
		HTTP:     c.HTTPClient,
		Header:   http.Header{"X-Api-Key": {c.APIKey}, "Accept": {"application/json"}},
		MapError: func(e *rest.Error) error { return e },
	}
	err := api.Call(ctx, http.MethodPost, op, nil, req, out)
	e, replied := errors.AsType[*rest.Error](err)
	switch {
	case err == nil:
		return nil
	case !replied:
		if _, sent := errors.AsType[*url.Error](err); sent {
			return model.Network(fmt.Errorf("exa %s: the search provider failed: %w", op, err))
		}
		return fmt.Errorf("exa %s: the search provider failed: %w", op, errors.Join(tacklr.ErrFailed, err))
	}
	body := strings.TrimSpace(string(e.Body))
	if len(body) > maxErrorBody {
		body = body[:maxErrorBody] + "…"
	}
	failed := fmt.Errorf("exa %s: status %d: %s", op, e.Code, cmp.Or(body, http.StatusText(e.Code)))
	switch {
	case rest.Retryable(e.Code):
		return model.Network(fmt.Errorf("the search provider failed: %w", failed))
	case e.Code/100 == 4 && e.Code != http.StatusUnauthorized && e.Code != http.StatusForbidden:
		return tacklr.Correction(failed, "the search provider rejected that request. Simplify the query or drop include_domains and retry")
	}
	return fmt.Errorf("the search provider failed: %w", errors.Join(tacklr.ErrFailed, failed))
}

// SearchRequest is the part of POST /search the tools send, in Exa's
// camelCase wire names.
type SearchRequest struct {
	Query          string           `json:"query"`
	Type           string           `json:"type,omitempty"`
	NumResults     int              `json:"numResults,omitempty"`
	IncludeDomains []string         `json:"includeDomains,omitempty"`
	Contents       *ContentsOptions `json:"contents,omitempty"`
}

// ContentsOptions is what a search extracts from each result.
type ContentsOptions struct {
	Highlights bool `json:"highlights,omitempty"`
}

// HighlightsOptions steers highlight extraction.
type HighlightsOptions struct {
	Query string `json:"query,omitempty"`
}

// TextOptions steers full-page text extraction.
type TextOptions struct {
	MaxCharacters int    `json:"maxCharacters,omitempty"`
	Verbosity     string `json:"verbosity,omitempty"`
}

// SearchResponse is the answer to POST /search.
type SearchResponse struct {
	Results []SearchResult  `json:"results"`
	Output  SynthesisOutput `json:"output"`
}

// SearchResult is one hit from Exa.
type SearchResult struct {
	Title         string   `json:"title"`
	URL           string   `json:"url"`
	PublishedDate string   `json:"publishedDate,omitempty"`
	Author        string   `json:"author,omitempty"`
	Text          string   `json:"text,omitempty"`
	Highlights    []string `json:"highlights,omitempty"`
}

// SynthesisOutput is Exa's synthesized answer: a string or a JSON object.
type SynthesisOutput struct {
	Content json.RawMessage `json:"content,omitempty"`
}

// ContentsRequest is POST /contents for known URLs.
type ContentsRequest struct {
	URLs       []string           `json:"urls"`
	Text       TextOptions        `json:"text"`
	Highlights *HighlightsOptions `json:"highlights,omitempty"`
}

// ContentsResponse is the answer to POST /contents.
type ContentsResponse struct {
	Results  []SearchResult      `json:"results"`
	Statuses []ContentsURLStatus `json:"statuses,omitempty"`
}

// ContentsURLStatus is one URL's outcome: Status is success or error.
type ContentsURLStatus struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Error  struct {
		Tag string `json:"tag,omitempty"`
	} `json:"error"`
}
