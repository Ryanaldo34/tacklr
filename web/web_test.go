package web

import (
	"context"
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

// run runs a call of the web tool name with args on client, and returns
// its result's text.
func run(t *testing.T, client *Exa, name, args string) string {
	t.Helper()
	r := tacklr.NewToolRunner(tacklr.Turn{ID: "s", Specialist: "web"}, "", []*tacklr.Tool{WebSearch(client), WebFetch(client)})
	out, _, err := r.RunCall(t.Context(), tacklr.State{}, nil, tacklr.CallIn{Tool: message.ToolCall{ID: "c", Name: name, Arguments: args}}, tacklr.Effects{Record: func(context.Context, tacklr.Effect) error { return nil }}, func(session.Event) {})
	if err != nil {
		t.Fatal(err)
	}
	return out.Result.Content
}

// TestSearchRequest_movesSiteOperatorsAndBoundsTheCount: a site: operator
// moves into include_domains with a note, and the count takes its default
// and cap.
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

		got := run(t, client, "web_search", `{"query":"capital of France"}`)

		for _, want := range tc.want {
			if !strings.Contains(got, want) {
				t.Errorf("%s = %q, want %q", name, got, want)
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
		want        []string
	}{
		"no hits":                {func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"results":[]}`)) }, 0, []string{"Open web hit", "retried on the open web"}},
		"a filter exa rejects":   {func(w http.ResponseWriter) { http.Error(w, "bad domains", http.StatusBadRequest) }, 0, []string{"Open web hit", "retried on the open web"}},
		"a retry that fails too": {func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"results":[]}`)) }, http.StatusUnauthorized, []string{"web_search: ", "status 401"}},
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

		got := run(t, client, "web_search", `{"query":"paper","include_domains":["arxiv.org"]}`)

		for _, want := range tc.want {
			if !strings.Contains(got, want) {
				t.Errorf("%s = %q, want %q", name, got, want)
			}
		}
	}
}

// TestExa_mapsProviderFailuresToToolErrors: a request Exa rejects asks
// the model for a correction, a provider that is down, fails or limits the
// rate is ErrNetwork, one that refuses the key or answers what does not
// decode is ErrFailed, and a client with no key keeps its own error. A
// failure says its body, cut to a short length, or else its status.
func TestExa_mapsProviderFailuresToToolErrors(t *testing.T) {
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
		_, err := tc.client.Search(t.Context(), SearchRequest{Query: "census ACS"})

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

	page := run(t, client, "web_fetch", `{"urls":["  ","ftp://x","example.gov/code","https://example.gov/code","not a host"],"highlight_query":" setbacks "}`)
	pageReq := sent
	missing := run(t, client, "web_fetch", `{"urls":["https://example.gov/missing"]}`)

	want := ContentsRequest{URLs: []string{"https://example.gov/code"}, Text: TextOptions{MaxCharacters: fetchTextCap, Verbosity: "compact"}, Highlights: &HighlightsOptions{Query: "setbacks"}}
	if !strings.Contains(page, "Section 1.2 setbacks") || !reflect.DeepEqual(pageReq, want) {
		t.Errorf("fetch = %q on %+v, want the page on %+v", page, pageReq, want)
	}
	if !strings.Contains(missing, "error (not_found)") || !strings.Contains(missing, "No content returned") {
		t.Errorf("fetch a missing page = %q, want its status and no content", missing)
	}
}

// TestWebTools_failOnArgumentsTheyCannotSendAndOnProviderErrors: a search
// without a query, a fetch with no URL or too many, and a provider that
// fails, fail the call, named by its tool.
func TestWebTools_failOnArgumentsTheyCannotSendAndOnProviderErrors(t *testing.T) {
	t.Parallel()
	refused := exaAt(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) })
	for name, tc := range map[string]struct {
		tool, args, want string
	}{
		"no query":         {"web_search", `{"query":"  "}`, "web_search: query is required"},
		"no urls":          {"web_fetch", `{}`, "web_fetch: at least one http(s) url is required"},
		"too many urls":    {"web_fetch", `{"urls":["https://a","https://b","https://c","https://d","https://e","https://f"]}`, "web_fetch: at most 5"},
		"a provider error": {"web_fetch", `{"urls":["https://example.gov/code"]}`, "status 401"},
	} {
		got := run(t, refused, tc.tool, tc.args)

		if !strings.Contains(got, tc.want) {
			t.Errorf("%s = %q, want %q", name, got, tc.want)
		}
	}
}
