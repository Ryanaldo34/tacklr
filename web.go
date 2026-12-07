package tacklr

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

	"github.com/ryanaldo34/tacklr/internal/builtins"
)

const (
	webDefaultResults = 8
	webMaxResults     = 10
	webMaxURLs        = 5
	webTextCap        = 4000
)

// exaRetry runs a search or a fetch that failed on the network again.
var exaRetry = Retry{Attempts: 3}

type webSearchArgs struct {
	Query          string   `json:"query"`
	IncludeDomains []string `json:"include_domains,omitempty"`
	NumResults     int      `json:"num_results,omitempty"`
}

// webSearchTool is web_search on client, in the agent host. A
// domain-filtered search Exa rejects or that finds nothing runs again on
// the open web.
func webSearchTool(d builtins.Data, client *Exa) *Tool {
	return builtin(d, "web_search", func(_ context.Context, args webSearchArgs, cc *CallContext) (string, error) {
		cc.EmitUpdate("Searching the web…")
		req, notes, err := webSearchRequest(args)
		if err != nil {
			return "", err
		}
		send := func(ctx context.Context, _ Attempt) (*exaSearchResponse, error) { return client.search(ctx, req) }
		resp, err := SideEffect(cc, "search", exaRetry, send)
		if len(req.IncludeDomains) > 0 && (errors.Is(err, ErrCorrection) || err == nil && len(resp.Results) == 0) {
			notes = append(notes, "No hits with include_domains; retried on the open web.")
			req.IncludeDomains = nil
			resp, err = SideEffect(cc, "open", exaRetry, send)
		}
		if err != nil {
			return "", err
		}
		return formatWebSearch(req.Query, resp, notes), nil
	})
}

var siteOperator = regexp.MustCompile(`(?i)\bsite:([^\s]+)`)

// webSearchRequest is the request Exa takes for args: site: operators move
// into include_domains with a note, and the result count takes its
// default and cap.
func webSearchRequest(args webSearchArgs) (exaSearchRequest, []string, error) {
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
		return exaSearchRequest{}, nil, Correctionf(ErrInvalid, "query is required. Pass a natural-language question or sentence")
	}
	n := args.NumResults
	if n <= 0 {
		n = webDefaultResults
	}
	return exaSearchRequest{
		Query:          query,
		Type:           "auto",
		NumResults:     min(n, webMaxResults),
		IncludeDomains: append(args.IncludeDomains, sites...),
		Contents:       &exaContentsOptions{Highlights: true},
	}, notes, nil
}

func formatWebSearch(query string, resp *exaSearchResponse, notes []string) string {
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
	b.WriteString(formatWebResults(resp.Results))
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

// formatWebResults writes the title, URL, metadata, highlights and text of
// each result.
func formatWebResults(results []exaResult) string {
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
			fmt.Fprintf(&b, "- Text: %s\n", truncateRunes(t, webTextCap))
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

type webFetchArgs struct {
	URLs           []string `json:"urls"`
	HighlightQuery string   `json:"highlight_query,omitempty"`
}

// webFetchTool is web_fetch on client, in the agent host. It reads each
// distinct http(s) URL's text, and its highlights on the highlight query
// when there is one.
func webFetchTool(d builtins.Data, client *Exa) *Tool {
	return builtin(d, "web_fetch", func(_ context.Context, args webFetchArgs, cc *CallContext) (string, error) {
		cc.EmitUpdate("Fetching page content…")
		req := exaContentsRequest{URLs: webFetchURLs(args.URLs), Text: exaTextOptions{MaxCharacters: webTextCap, Verbosity: "compact"}}
		switch {
		case len(req.URLs) == 0:
			return "", Correctionf(ErrInvalid, "at least one http(s) url is required. Pass the page URLs to read")
		case len(req.URLs) > webMaxURLs:
			return "", Correctionf(ErrInvalid, "at most %d urls per call. Fetch the most relevant pages first", webMaxURLs)
		}
		if q := strings.TrimSpace(args.HighlightQuery); q != "" {
			req.Highlights = &exaHighlights{Query: q}
		}
		resp, err := SideEffect(cc, "fetch", exaRetry, func(ctx context.Context, _ Attempt) (*exaContentsResponse, error) {
			return client.contents(ctx, req)
		})
		if err != nil {
			return "", err
		}
		return formatWebFetch(len(req.URLs), resp), nil
	})
}

// formatWebFetch is the text of resp, Exa's answer for n URLs: each page it
// read, and the status of each URL it could not read.
func formatWebFetch(n int, resp *exaContentsResponse) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Web fetch results\nURLs requested: %d\n", n)
	for _, st := range resp.Statuses {
		if strings.EqualFold(st.Status, "error") {
			fmt.Fprintf(&b, "\n## Status: %s\n- Outcome: error (%s)\n", st.ID, cmp.Or(st.Error.Tag, st.Status))
		}
	}
	if len(resp.Results) == 0 {
		b.WriteString("\nNo content returned. Check the URLs are publicly reachable, or search again for a better link.")
		return b.String()
	}
	fmt.Fprintf(&b, "Pages: %d\n", len(resp.Results))
	b.WriteString(formatWebResults(resp.Results))
	return strings.TrimRight(b.String(), "\n")
}

// webFetchURLs is each distinct http(s) URL of in, https when it names no
// scheme.
func webFetchURLs(in []string) []string {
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
