package web

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr/internal/rest"
)

const (
	defaultBaseURL = "https://api.exa.ai"
	defaultTimeout = 45 * time.Second
	maxErrorBody   = 512
)

// ErrService is a host/network/auth/rate-limit failure (not a model-fixable query).
var ErrService = errors.New("service failed")

// StatusError is an Exa HTTP status. QueryFixable is a 4xx the model can correct
// (not 401/403/429). Those plus 5xx unwrap as ErrService.
type StatusError struct {
	Op     string
	Status int
	Body   string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("exa %s: status %d: %s", e.Op, e.Status, e.Body)
}

func (e *StatusError) Unwrap() error {
	if e.Status == 401 || e.Status == 403 || e.Status == 429 || e.Status >= 500 {
		return ErrService
	}
	return nil
}

func (e *StatusError) QueryFixable() bool {
	return e.Status >= 400 && e.Status < 500 && e.Status != 401 && e.Status != 403 && e.Status != 429
}

func (e *StatusError) PublicationDomain() bool {
	return strings.Contains(e.Body, "UNSUPPORTED_PUBLICATION") ||
		strings.Contains(strings.ToLower(e.Body), "not supported for category=publication")
}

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

// Search performs POST /search. req.Query must be non-empty.
func (c *Exa) Search(ctx context.Context, req SearchRequest) (*SearchResponse, error) {
	if strings.TrimSpace(req.Query) == "" {
		return nil, fmt.Errorf("exa: query is required")
	}
	var out SearchResponse
	if err := c.post(ctx, "search", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Contents performs POST /contents for known URLs (or prior result ids).
// Provide at least one of URLs or IDs.
func (c *Exa) Contents(ctx context.Context, req ContentsRequest) (*ContentsResponse, error) {
	if len(req.URLs) == 0 && len(req.IDs) == 0 {
		return nil, fmt.Errorf("exa: urls or ids is required")
	}
	if len(req.URLs) > 0 && len(req.IDs) > 0 {
		return nil, fmt.Errorf("exa: provide urls or ids, not both")
	}
	var out ContentsResponse
	if err := c.post(ctx, "contents", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// post sends req to op and decodes the answer into out. An error status
// is a *StatusError; any other failure, such as a network failure or an
// answer that does not decode, is ErrService.
func (c *Exa) post(ctx context.Context, op string, req, out any) error {
	if c.APIKey == "" {
		return fmt.Errorf("exa: API key is required")
	}
	api := rest.Client{
		Base:   strings.TrimRight(c.BaseURL, "/") + "/",
		HTTP:   c.HTTPClient,
		Header: http.Header{"X-Api-Key": {c.APIKey}, "Accept": {"application/json"}},
		MapError: func(e *rest.Error) error {
			body := strings.TrimSpace(string(e.Body))
			if len(body) > maxErrorBody {
				body = body[:maxErrorBody] + "…"
			}
			return &StatusError{Op: op, Status: e.Code, Body: cmp.Or(body, http.StatusText(e.Code))}
		},
	}
	err := api.Call(ctx, http.MethodPost, op, nil, req, out)
	if _, ok := errors.AsType[*StatusError](err); err != nil && !ok {
		return fmt.Errorf("exa %s: %w", op, errors.Join(ErrService, err))
	}
	return err
}

// SearchRequest is the subset of POST /search we use for agent tools.
// JSON names match Exa’s camelCase wire format.
type SearchRequest struct {
	Query              string           `json:"query"`
	Type               string           `json:"type,omitempty"`
	NumResults         int              `json:"numResults,omitempty"`
	Category           string           `json:"category,omitempty"`
	IncludeDomains     []string         `json:"includeDomains,omitempty"`
	ExcludeDomains     []string         `json:"excludeDomains,omitempty"`
	StartPublishedDate string           `json:"startPublishedDate,omitempty"`
	EndPublishedDate   string           `json:"endPublishedDate,omitempty"`
	UserLocation       string           `json:"userLocation,omitempty"`
	SystemPrompt       string           `json:"systemPrompt,omitempty"`
	Contents           *ContentsOptions `json:"contents,omitempty"`
}

// ContentsOptions controls extraction and freshness on each result.
type ContentsOptions struct {
	Highlights  any  `json:"highlights,omitempty"` // bool or HighlightsOptions
	Text        any  `json:"text,omitempty"`       // bool or TextOptions
	MaxAgeHours *int `json:"maxAgeHours,omitempty"`
}

// HighlightsOptions steers highlight extraction.
type HighlightsOptions struct {
	Query         string `json:"query,omitempty"`
	MaxCharacters int    `json:"maxCharacters,omitempty"`
}

// TextOptions steers full-page text extraction.
type TextOptions struct {
	MaxCharacters int    `json:"maxCharacters,omitempty"`
	Verbosity     string `json:"verbosity,omitempty"` // compact | standard | full
}

// SearchResponse is the JSON body for a successful non-streaming /search call.
type SearchResponse struct {
	Results []SearchResult   `json:"results"`
	Output  *SynthesisOutput `json:"output,omitempty"`
}

// SearchResult is one hit from Exa.
type SearchResult struct {
	Title         string   `json:"title"`
	URL           string   `json:"url"`
	PublishedDate string   `json:"publishedDate,omitempty"`
	Author        string   `json:"author,omitempty"`
	Text          string   `json:"text,omitempty"`
	Highlights    []string `json:"highlights,omitempty"`
	Summary       string   `json:"summary,omitempty"`
}

// SynthesisOutput holds optional deep-search / schema synthesis.
// Content may be a string or a JSON object depending on outputSchema.
type SynthesisOutput struct {
	Content json.RawMessage `json:"content,omitempty"`
}

// ContentsRequest is POST /contents (known URLs or prior result ids).
// Provide urls or ids, not both. Content options are top-level (not nested).
type ContentsRequest struct {
	URLs        []string `json:"urls,omitempty"`
	IDs         []string `json:"ids,omitempty"`
	Text        any      `json:"text,omitempty"`       // bool or TextOptions
	Highlights  any      `json:"highlights,omitempty"` // bool or HighlightsOptions
	MaxAgeHours *int     `json:"maxAgeHours,omitempty"`
}

// ContentsResponse is the body for a successful POST /contents call.
type ContentsResponse struct {
	Results  []SearchResult      `json:"results"`
	Statuses []ContentsURLStatus `json:"statuses,omitempty"`
}

// ContentsURLStatus reports per-URL fetch outcome from /contents.
type ContentsURLStatus struct {
	ID     string `json:"id"`
	Status string `json:"status"` // success | error
	Error  *struct {
		Tag string `json:"tag,omitempty"`
	} `json:"error,omitempty"`
}
