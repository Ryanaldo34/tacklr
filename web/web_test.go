package web

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// exaAt is an Exa client of a test server that answers with handler.
func exaAt(t *testing.T, handler http.HandlerFunc) *Exa {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	client := NewExa("k")
	client.BaseURL = srv.URL
	client.HTTPClient = srv.Client()
	return client
}

func searchOn(t *testing.T, client *Exa) func(string, SearchRequest) (*SearchResponse, error) {
	return func(_ string, req SearchRequest) (*SearchResponse, error) { return client.Search(t.Context(), req) }
}

func fetchOn(t *testing.T, client *Exa) func(ContentsRequest) (*ContentsResponse, error) {
	return func(req ContentsRequest) (*ContentsResponse, error) { return client.Contents(t.Context(), req) }
}

// TestSearchRequest_movesSiteOperatorsAndBoundsTheCount: a site: operator
// moves into include_domains with a note, the count takes its default and
// cap, and a blank query fails.
func TestSearchRequest_movesSiteOperatorsAndBoundsTheCount(t *testing.T) {
	t.Parallel()
	highlights := &ContentsOptions{Highlights: true}
	for name, tc := range map[string]struct {
		args  searchArgs
		want  SearchRequest
		notes int
	}{
		"only a query": {searchArgs{Query: " q "}, SearchRequest{Query: "q", Type: "auto", NumResults: searchDefaultResults, Contents: highlights}, 0},
		"a count above the cap": {
			searchArgs{Query: "q", NumResults: 20, IncludeDomains: []string{"bls.gov"}},
			SearchRequest{Query: "q", Type: "auto", NumResults: searchMaxResults, IncludeDomains: []string{"bls.gov"}, Contents: highlights}, 0,
		},
		"a site: operator": {
			searchArgs{Query: "site:https://census.gov/ ACS 5-year API"},
			SearchRequest{Query: "ACS 5-year API", Type: "auto", NumResults: searchDefaultResults, IncludeDomains: []string{"census.gov"}, Contents: highlights}, 1,
		},
		"only a site: operator": {
			searchArgs{Query: "site:census.gov"},
			SearchRequest{Query: "census.gov", Type: "auto", NumResults: searchDefaultResults, IncludeDomains: []string{"census.gov"}, Contents: highlights}, 1,
		},
	} {
		got, notes, err := searchRequest(tc.args)

		if err != nil || !reflect.DeepEqual(got, tc.want) || len(notes) != tc.notes {
			t.Errorf("%s = %+v notes %q %v, want %+v and %d notes", name, got, notes, err, tc.want, tc.notes)
		}
	}
	if _, err := search(searchArgs{Query: "  "}, nil); err == nil || !strings.Contains(err.Error(), "query is required") {
		t.Errorf("search with a blank query = %v, want query is required", err)
	}
}

// TestSearch_formatsWhatExaFinds: web_search lists each result with what
// Exa returned for it, and Exa's synthesized answer, or says it found
// nothing.
func TestSearch_formatsWhatExaFinds(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		answer string
		want   []string
	}{
		"a full result and a text answer": {
			`{"results":[{"title":"Paris","url":"https://example.com/paris","highlights":["Paris is the capital",""],"text":"Paris is the capital of France.","author":"Ed","publishedDate":"2024-01-01"}],"output":{"content":"Paris it is."}}`,
			[]string{"## 1. Paris", "https://example.com/paris", "Published: 2024-01-01 | Author: Ed", "Paris is the capital", "Text: Paris is the capital of France.", "Paris it is."},
		},
		"an untitled result with a long highlight and a structured answer": {
			`{"results":[{"url":"https://example.com/x","highlights":["` + strings.Repeat("h", 900) + `"]}],"output":{"content":{"answer":"ok"}}}`,
			[]string{"(untitled)", strings.Repeat("h", 800) + "…", `"answer": "ok"`},
		},
		"no results": {`{"results":[]}`, []string{"No results found"}},
	} {
		client := exaAt(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(tc.answer)) })

		got, err := search(searchArgs{Query: "capital of France"}, searchOn(t, client))

		for _, want := range tc.want {
			if err != nil || !strings.Contains(got, want) {
				t.Errorf("%s = %q %v, want %q", name, got, err, want)
			}
		}
	}
}

// TestSearch_retriesOnTheOpenWebWhenTheDomainFilterFails: a search on
// include_domains that finds nothing, or that Exa rejects, runs again
// without them; a retry that fails is the tool's failure.
func TestSearch_retriesOnTheOpenWebWhenTheDomainFilterFails(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		filtered    func(http.ResponseWriter)
		retryStatus int
	}{
		"no hits":                {func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"results":[]}`)) }, 0},
		"a filter exa rejects":   {func(w http.ResponseWriter) { http.Error(w, "bad domains", http.StatusBadRequest) }, 0},
		"a retry that fails too": {func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"results":[]}`)) }, http.StatusBadGateway},
	} {
		client := exaAt(t, func(w http.ResponseWriter, r *http.Request) {
			var req SearchRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			switch {
			case len(req.IncludeDomains) > 0:
				tc.filtered(w)
			case tc.retryStatus != 0:
				w.WriteHeader(tc.retryStatus)
			default:
				_, _ = w.Write([]byte(`{"results":[{"title":"Open web hit","url":"https://example.com"}]}`))
			}
		})

		got, err := search(searchArgs{Query: "paper", IncludeDomains: []string{"arxiv.org"}}, searchOn(t, client))

		if tc.retryStatus != 0 {
			if !errors.Is(err, tacklr.ErrNetwork) {
				t.Errorf("%s = %v, want ErrNetwork", name, err)
			}
			continue
		}
		if err != nil || !strings.Contains(got, "Open web hit") || !strings.Contains(got, "retried on the open web") {
			t.Errorf("%s = %q %v, want the open-web hit and a note", name, got, err)
		}
	}
}

// TestSearch_mapsProviderFailuresToToolErrors: a request Exa rejects asks
// the model for a correction, a provider that is down, fails or limits the
// rate is ErrNetwork, one that refuses the key or answers what does not
// decode is ErrFailed, and a client with no key keeps its own error. A
// failure says its body, cut to a short length, or else its status.
func TestSearch_mapsProviderFailuresToToolErrors(t *testing.T) {
	t.Parallel()
	answering := func(status int, body string) *Exa {
		return exaAt(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		})
	}
	down := answering(http.StatusOK, "")
	down.BaseURL = "http://127.0.0.1:1"

	for name, tc := range map[string]struct {
		client *Exa
		is     error
		want   string
	}{
		"a request exa rejects":           {answering(http.StatusBadRequest, `{"error":"bad query"}`), tacklr.ErrCorrection, "Simplify the query"},
		"a refused key":                   {answering(http.StatusUnauthorized, "no"), tacklr.ErrFailed, "status 401: no"},
		"a rate limit":                    {answering(http.StatusTooManyRequests, `{"error":"rate limited"}`), tacklr.ErrNetwork, "search provider failed"},
		"a provider that does not answer": {down, tacklr.ErrNetwork, "connection refused"},
		"a response that is not json":     {answering(http.StatusOK, "not-json"), tacklr.ErrFailed, "search provider failed"},
		"a failure with no body":          {answering(http.StatusInternalServerError, ""), tacklr.ErrNetwork, "status 500: Internal Server Error"},
		"a long failure":                  {answering(http.StatusBadGateway, strings.Repeat("x", 600)), tacklr.ErrNetwork, "status 502: " + strings.Repeat("x", 512) + "…"},
		"a client with no key":            {NewExa(""), nil, "API key is required"},
	} {
		_, err := search(searchArgs{Query: "census ACS"}, searchOn(t, tc.client))

		if err == nil || (tc.is != nil && !errors.Is(err, tc.is)) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s = %v, want %v naming %q", name, err, tc.is, tc.want)
		}
	}
}

// TestFetch_readsEachURLOnceAndReportsOnesExaCouldNotRead: web_fetch asks
// Exa for the text of each distinct http(s) URL, with highlights on the
// highlight query, and returns each page Exa read and the status of a URL
// it could not read.
func TestFetch_readsEachURLOnceAndReportsOnesExaCouldNotRead(t *testing.T) {
	t.Parallel()
	var sent ContentsRequest
	client := exaAt(t, func(w http.ResponseWriter, r *http.Request) {
		var req ContentsRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		sent = req
		if req.URLs[0] == "https://example.gov/missing" {
			_, _ = w.Write([]byte(`{"results":[],"statuses":[{"id":"https://example.gov/missing","status":"error","error":{"tag":"not_found"}}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"results":[{"title":"City Code","url":"https://example.gov/code","text":"Section 1.2 setbacks"}]}`))
	})

	page, pageErr := fetch(fetchArgs{URLs: []string{"  ", "ftp://x", "example.gov/code", "https://example.gov/code", "not a host"}, HighlightQuery: " setbacks "}, fetchOn(t, client))
	pageReq := sent
	missing, missingErr := fetch(fetchArgs{URLs: []string{"https://example.gov/missing"}}, fetchOn(t, client))

	want := ContentsRequest{URLs: []string{"https://example.gov/code"}, Text: TextOptions{MaxCharacters: fetchTextCap, Verbosity: "compact"}, Highlights: &HighlightsOptions{Query: "setbacks"}}
	if pageErr != nil || !strings.Contains(page, "Section 1.2 setbacks") || !reflect.DeepEqual(pageReq, want) {
		t.Errorf("fetch = %q %v on %+v, want the page on %+v", page, pageErr, pageReq, want)
	}
	if missingErr != nil || !strings.Contains(missing, "error (not_found)") || !strings.Contains(missing, "No content returned") {
		t.Errorf("fetch a missing page = %q %v, want its status and no content", missing, missingErr)
	}
}

// TestFetch_failsOnURLsItCannotSendAndOnProviderErrors: no URLs or too
// many fail before a request, and a provider that fails is ErrNetwork.
func TestFetch_failsOnURLsItCannotSendAndOnProviderErrors(t *testing.T) {
	t.Parallel()
	down := exaAt(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) })
	for name, tc := range map[string]struct {
		urls []string
		is   error
		want string
	}{
		"no urls":          {nil, nil, "at least one"},
		"too many urls":    {[]string{"https://a", "https://b", "https://c", "https://d", "https://e", "https://f"}, nil, "at most 5"},
		"a provider error": {[]string{"https://example.gov/code"}, tacklr.ErrNetwork, "search provider failed"},
	} {
		_, err := fetch(fetchArgs{URLs: tc.urls}, fetchOn(t, down))

		if err == nil || (tc.is != nil && !errors.Is(err, tc.is)) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s = %v, want %v naming %q", name, err, tc.is, tc.want)
		}
	}
}

// TestWebTools_aMissingArgumentIsNamedByItsTool: a search without a query
// and a fetch without a URL fail before they reach Exa, named by their
// tool.
func TestWebTools_aMissingArgumentIsNamedByItsTool(t *testing.T) {
	t.Parallel()
	exa := NewExa("k")
	r := tacklr.NewToolRunner(tacklr.Turn{ID: "s", Specialist: "web"}, "", []*tacklr.Tool{WebSearch(exa), WebFetch(exa)})
	for name, want := range map[string]string{
		"web_search": "web_search: query is required",
		"web_fetch":  "web_fetch: at least one http(s) url is required",
	} {
		out, _, err := r.RunCall(t.Context(), tacklr.State{}, nil, tacklr.CallIn{Tool: message.ToolCall{ID: "c", Name: name, Arguments: "{}"}}, tacklr.Effects{}, func(session.Event) {})

		if err != nil || out.Result == nil || !strings.HasPrefix(out.Result.Content, want) {
			t.Errorf("%s = %+v %v, want %q", name, out.Result, err, want)
		}
	}
}
