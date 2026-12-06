// Package web is the web_search and web_fetch tools on Exa's Search and
// Contents APIs.
package web

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
)

const (
	searchDefaultResults = 8
	searchMaxResults     = 10
	fetchMaxURLs         = 5
	fetchTextCap         = 4000
	toolTimeout          = 60 * time.Second
)

// exaRetry runs a search or a fetch that failed on the network again.
var exaRetry = tacklr.Retry{Attempts: 3}

type searchArgs struct {
	Query          string   `json:"query" desc:"Natural-language question or sentence naming the subject, place, and what you need. Do not use site: or keyword soup."`
	IncludeDomains []string `json:"include_domains,omitempty" desc:"Optional hostnames or path prefixes to restrict results (census.gov, learn.microsoft.com). Omit for the open web."`
	NumResults     int      `json:"num_results,omitempty" desc:"How many results to return (1-10). Default 8."`
}

const searchDescription = `Search the live web and return compact result excerpts.

Pass a natural-language question. Optionally set include_domains to stay on specific hosts (census.gov, bls.gov). Do not use site: in the query.

Default: query only. For a known page URL, use web_fetch instead of searching again.`

// WebSearch is the web_search tool on client.
func WebSearch(client *Exa) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{
		Name:        "web_search",
		DisplayName: "Search: {query}",
		Description: searchDescription,
		Category:    message.ToolCategorySearch,
		Access:      tacklr.ToolReadAccess,
		Timeout:     toolTimeout,
		Handler: func(args searchArgs, cc *tacklr.CallContext) (string, error) {
			cc.EmitUpdate("Searching the web…")
			return search(args, func(key string, req SearchRequest) (*SearchResponse, error) {
				return tacklr.SideEffect(cc, key, exaRetry, func(ctx context.Context, _ tacklr.Attempt) (*SearchResponse, error) {
					return client.Search(ctx, req)
				})
			})
		},
	})
}

var siteOperator = regexp.MustCompile(`(?i)\bsite:([^\s]+)`)

// search is web_search's run on args: send sends a request, as the side
// effect key. A domain-filtered search Exa rejects or that finds nothing
// runs again on the open web, as the side effect "open".
func search(args searchArgs, send func(key string, req SearchRequest) (*SearchResponse, error)) (string, error) {
	req, notes, err := searchRequest(args)
	if err != nil {
		return "", err
	}
	resp, err := send("search", req)
	if len(req.IncludeDomains) > 0 && (errors.Is(err, tacklr.ErrCorrection) || err == nil && len(resp.Results) == 0) {
		notes = append(notes, "No hits with include_domains; retried on the open web.")
		req.IncludeDomains = nil
		resp, err = send("open", req)
	}
	if err != nil {
		return "", err
	}
	return formatSearch(req.Query, resp, notes), nil
}

// searchRequest is the request Exa takes for args: site: operators move
// into include_domains with a note, and the result count takes its
// default and cap.
func searchRequest(args searchArgs) (SearchRequest, []string, error) {
	var notes, sites []string
	for _, m := range siteOperator.FindAllStringSubmatch(args.Query, -1) {
		host := strings.TrimSuffix(strings.TrimPrefix(strings.TrimPrefix(strings.Trim(m[1], `"'`), "https://"), "http://"), "/")
		if host != "" {
			sites = append(sites, host)
		}
	}
	query := strings.Join(strings.Fields(siteOperator.ReplaceAllString(args.Query, " ")), " ")
	if len(sites) > 0 {
		notes = append(notes, "Moved site: from the query into include_domains.")
		if query == "" {
			query = sites[0]
		}
	}
	if query == "" {
		return SearchRequest{}, nil, fmt.Errorf("query is required. Pass a natural-language question or sentence")
	}
	n := args.NumResults
	if n <= 0 {
		n = searchDefaultResults
	}
	return SearchRequest{
		Query:          query,
		Type:           "auto",
		NumResults:     min(n, searchMaxResults),
		IncludeDomains: append(args.IncludeDomains, sites...),
		Contents:       &ContentsOptions{Highlights: true},
	}, notes, nil
}

func formatSearch(query string, resp *SearchResponse, notes []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Web search results\nQuery: %s\n", query)
	if len(notes) > 0 {
		fmt.Fprintf(&b, "Adjusted: %s\n", strings.Join(notes, " "))
	}
	if len(resp.Results) == 0 {
		b.WriteString("\nNo results found. Try a more specific natural-language query, or fetch a known URL with web_fetch.")
		return b.String()
	}
	fmt.Fprintf(&b, "Results: %d\n", len(resp.Results))
	b.WriteString(formatResults(resp.Results))
	if len(resp.Output.Content) > 0 {
		b.WriteString("\n## Synthesized output\n")
		var v any
		_ = json.Unmarshal(resp.Output.Content, &v)
		s, ok := v.(string)
		if !ok {
			pretty, _ := json.MarshalIndent(v, "", "  ")
			s = string(pretty)
		}
		b.WriteString(truncateRunes(s, 4000))
	}
	return strings.TrimRight(b.String(), "\n")
}

// formatResults writes the title, URL, metadata, highlights and text of
// each result.
func formatResults(results []SearchResult) string {
	var b strings.Builder
	for i, r := range results {
		fmt.Fprintf(&b, "\n## %d. %s\n", i+1, cmp.Or(strings.TrimSpace(r.Title), "(untitled)"))
		if r.URL != "" {
			fmt.Fprintf(&b, "- URL: %s\n", r.URL)
		}
		var meta []string
		if r.PublishedDate != "" {
			meta = append(meta, "Published: "+r.PublishedDate)
		}
		if r.Author != "" {
			meta = append(meta, "Author: "+r.Author)
		}
		if len(meta) > 0 {
			fmt.Fprintf(&b, "- %s\n", strings.Join(meta, " | "))
		}
		if len(r.Highlights) > 0 {
			b.WriteString("- Highlights:\n")
			for _, h := range r.Highlights {
				if h = strings.TrimSpace(h); h != "" {
					fmt.Fprintf(&b, "  - %s\n", truncateRunes(h, 800))
				}
			}
		}
		if t := strings.TrimSpace(r.Text); t != "" {
			fmt.Fprintf(&b, "- Text: %s\n", truncateRunes(t, fetchTextCap))
		}
	}
	return b.String()
}

func truncateRunes(s string, maxLen int) string {
	r := []rune(s)
	if len(r) <= maxLen {
		return s
	}
	return string(r[:maxLen]) + "…"
}

type fetchArgs struct {
	URLs           []string `json:"urls" desc:"One or more https page URLs to read (1-5). Use after web_search or when a citation already gave a URL."`
	HighlightQuery string   `json:"highlight_query,omitempty" desc:"Optional focus phrase to extract from long pages."`
}

const fetchDescription = `Read the body of known web page URLs.

Use when you already have URLs from web_search, the user, or a citation. Do not use for open-ended discovery — search first. Prefer 1–3 URLs per call.`

// WebFetch is the web_fetch tool on client.
func WebFetch(client *Exa) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{
		Name:        "web_fetch",
		DisplayName: "Web Fetch",
		Description: fetchDescription,
		Category:    message.ToolCategoryFetch,
		Access:      tacklr.ToolReadAccess,
		Timeout:     toolTimeout,
		Handler: func(args fetchArgs, cc *tacklr.CallContext) (string, error) {
			cc.EmitUpdate("Fetching page content…")
			return fetch(args, func(req ContentsRequest) (*ContentsResponse, error) {
				return tacklr.SideEffect(cc, "fetch", exaRetry, func(ctx context.Context, _ tacklr.Attempt) (*ContentsResponse, error) {
					return client.Contents(ctx, req)
				})
			})
		},
	})
}

// fetch is web_fetch's run on args: send sends the request. It reads each
// distinct http(s) URL's text, and its highlights on the highlight query
// when there is one.
func fetch(args fetchArgs, send func(req ContentsRequest) (*ContentsResponse, error)) (string, error) {
	req := ContentsRequest{URLs: fetchURLs(args.URLs), Text: TextOptions{MaxCharacters: fetchTextCap, Verbosity: "compact"}}
	switch {
	case len(req.URLs) == 0:
		return "", fmt.Errorf("at least one http(s) url is required")
	case len(req.URLs) > fetchMaxURLs:
		return "", fmt.Errorf("at most %d urls per call; fetch the most relevant pages first", fetchMaxURLs)
	}
	if q := strings.TrimSpace(args.HighlightQuery); q != "" {
		req.Highlights = &HighlightsOptions{Query: q}
	}
	resp, err := send(req)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# Web fetch results\nURLs requested: %d\n", len(req.URLs))
	for _, st := range resp.Statuses {
		if strings.EqualFold(st.Status, "error") {
			fmt.Fprintf(&b, "\n## Status: %s\n- Outcome: error (%s)\n", st.ID, cmp.Or(st.Error.Tag, st.Status))
		}
	}
	if len(resp.Results) == 0 {
		b.WriteString("\nNo content returned. Check the URLs are publicly reachable, or search again for a better link.")
		return b.String(), nil
	}
	fmt.Fprintf(&b, "Pages: %d\n", len(resp.Results))
	b.WriteString(formatResults(resp.Results))
	return strings.TrimRight(b.String(), "\n"), nil
}

// fetchURLs is each distinct http(s) URL of in, https when it names no
// scheme.
func fetchURLs(in []string) []string {
	var out []string
	for _, raw := range in {
		u := strings.TrimSpace(raw)
		if u == "" {
			continue
		}
		if !strings.Contains(u, "://") {
			u = "https://" + u
		}
		parsed, err := url.Parse(u)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			continue
		}
		if key := parsed.String(); !slices.Contains(out, key) {
			out = append(out, key)
		}
	}
	return out
}
