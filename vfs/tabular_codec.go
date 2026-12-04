package vfs

import (
	"bytes"
	"context"
	"path"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/net/html"
)

// SheetNormalizer converts a workbook format to []Sheet.
type SheetNormalizer interface {
	DecodeSheets(ctx context.Context, path, mediaType string, data []byte) ([]Sheet, []NamedRange, error)
}

// TabularCodec adapts a SheetNormalizer to the VFS codec registry.
// Decode yields a grid checkout.
type TabularCodec struct {
	Types      []string
	Normalizer SheetNormalizer
}

func (c TabularCodec) MediaTypes() []string { return c.Types }

func (c TabularCodec) Decode(ctx context.Context, virtualPath, mediaType string, data []byte) (Document, error) {
	sheets, named, err := c.Normalizer.DecodeSheets(ctx, virtualPath, mediaType, data)
	if err != nil {
		return nil, err
	}
	return adoptTabularDocument(virtualPath, mediaType, sheets, named)
}

// SheetsCodec decodes a Google Sheet: the JSON of the Sheets API
// (spreadsheets.get with grid data), or its HTML export, zipped or not.
type SheetsCodec struct{}

func (SheetsCodec) MediaTypes() []string {
	return []string{mimeGoogleSpreadsheet}
}

func (SheetsCodec) Decode(ctx context.Context, virtualPath, mediaType string, data []byte) (Document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var sheets []Sheet
	var named []NamedRange
	var err error
	if looksLikeJSON(data) {
		sheets, named, err = decodeSheetsJSON(data)
	} else {
		sheets, err = decodeSheetsHTML(data)
	}
	if err != nil {
		return nil, err
	}
	return adoptTabularDocument(virtualPath, mediaType, sheets, named)
}

// decodeSheetsHTML is the sheets of an HTML export: each HTML file of a
// zip but its index, or the one page.
func decodeSheetsHTML(data []byte) ([]Sheet, error) {
	files := []htmlFile{{body: data}}
	if looksLikeZip(data) {
		all, err := unzipHTML(data)
		if err != nil {
			return nil, err
		}
		files = slices.DeleteFunc(slices.Clone(all), func(f htmlFile) bool { return strings.EqualFold(path.Base(f.name), "index.html") })
		if len(files) == 0 {
			files = all
		}
	}
	var out []Sheet
	for _, f := range files {
		if !utf8.Valid(f.body) {
			return nil, ErrInvalidUTF8
		}
		part, err := parseSheetsHTML(f.body, f.title)
		if err != nil {
			return nil, err
		}
		out = append(out, part...)
	}
	return out, nil
}

func parseSheetsHTML(raw []byte, fallback string) ([]Sheet, error) {
	doc, err := html.Parse(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	body := findHTMLBody(doc)
	if body == nil {
		body = doc
	}
	tables := collectHTMLTables(body)
	if len(tables) == 0 {
		title := fallback
		if title == "" {
			title = firstHTMLTitle(doc)
		}
		if title == "" {
			title = "Sheet1"
		}
		return []Sheet{{Title: title}}, nil
	}
	if fallback == "" {
		fallback = firstHTMLTitle(doc)
	}
	out := make([]Sheet, 0, len(tables))
	for i, grid := range tables {
		title := "Sheet" + strconv.Itoa(i+1)
		if i == 0 && fallback != "" {
			title = fallback
		}
		sh := Sheet{Title: title, Cells: cellsFromStrings(grid)}
		trimSheet(&sh)
		out = append(out, sh)
	}
	return out, nil
}

func collectHTMLTables(n *html.Node) [][][]string {
	var out [][][]string
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.ElementNode && strings.EqualFold(n.Data, "table") {
			if grid, ok := tableGrid(n); ok {
				out = append(out, grid)
			}
			return
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(n)
	return out
}

func tableGrid(n *html.Node) ([][]string, bool) {
	var rows [][]string
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.ElementNode && strings.EqualFold(n.Data, "tr") {
			var cells []string
			for c := n.FirstChild; c != nil; c = c.NextSibling {
				if c.Type == html.ElementNode && (strings.EqualFold(c.Data, "td") || strings.EqualFold(c.Data, "th")) {
					cells = append(cells, cellHTMLText(c))
				}
			}
			if len(cells) > 0 {
				rows = append(rows, cells)
			}
			return
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			if c.Type == html.ElementNode {
				walk(c)
			}
		}
	}
	walk(n)
	if len(rows) == 0 {
		return nil, false
	}
	return padStringGrid(rows), true
}

func cellHTMLText(n *html.Node) string {
	var b strings.Builder
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.TextNode {
			b.WriteString(n.Data)
			return
		}
		if n.Type == html.ElementNode && strings.EqualFold(n.Data, "br") {
			b.WriteByte('\n')
			return
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(n)
	return strings.TrimSpace(b.String())
}

func firstHTMLTitle(n *html.Node) string {
	if n.Type == html.ElementNode && strings.EqualFold(n.Data, "title") {
		return strings.TrimSpace(FormatInline(collectInline(n, nil)))
	}
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		if t := firstHTMLTitle(c); t != "" {
			return t
		}
	}
	return ""
}
