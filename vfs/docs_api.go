package vfs

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/google/docs"
	"github.com/ryanaldo34/tacklr/internal/rest"
)

// NativeAPI reads a native Google file as the JSON of its own API: a Doc
// from the Docs API, a Sheet from the Sheets API. DocsCodec and SheetsCodec
// decode it.
type NativeAPI interface {
	Get(ctx context.Context, fileID string) ([]byte, error)
}

// googleNative implements NativeAPI with one GET of path plus the file ID.
type googleNative struct {
	c    rest.Client
	path string
	q    url.Values
}

// NewGoogleDocs returns the NativeAPI of Google Docs (documents.get with
// every tab), which authenticates with holder (required). base is the API
// root ("" for Google's); httpClient nil is http.DefaultClient.
func NewGoogleDocs(holder *TokenHolder, base string, httpClient *http.Client) NativeAPI {
	return googleNative{
		c:    apiClient(holder, base, "https://docs.googleapis.com/", httpClient, replyErr),
		path: "v1/documents/",
		q:    url.Values{"includeTabsContent": {"true"}},
	}
}

// NewGoogleSheets returns the NativeAPI of Google Sheets (spreadsheets.get
// with grid data and named ranges), which authenticates with holder
// (required). base is the API root ("" for Google's); httpClient nil is
// http.DefaultClient.
func NewGoogleSheets(holder *TokenHolder, base string, httpClient *http.Client) NativeAPI {
	return googleNative{
		c:    apiClient(holder, base, "https://sheets.googleapis.com/", httpClient, replyErr),
		path: "v4/spreadsheets/",
		q:    url.Values{"includeGridData": {"true"}, "fields": {"sheets.properties,sheets.data,namedRanges"}},
	}
}

// Get implements NativeAPI.
func (g googleNative) Get(ctx context.Context, fileID string) ([]byte, error) {
	res, err := g.c.Media(ctx, g.path+url.PathEscape(fileID), g.q, nil)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	return readAll(res.Body, res.ContentLength)
}

// looksLikeJSON reports whether data is a JSON object, as the Docs and
// Sheets APIs answer, rather than an HTML export.
func looksLikeJSON(data []byte) bool {
	return strings.HasPrefix(strings.TrimSpace(string(data[:min(len(data), 64)])), "{")
}

// decodeDocsJSON is the rich document of a documents.get reply: every tab
// and child tab in order, or the body of a document read without tabs.
func decodeDocsJSON(virtualPath, mediaType string, data []byte) (Document, error) {
	var d docs.Document
	if err := json.Unmarshal(data, &d); err != nil {
		return nil, err
	}
	var blocks []Block
	var tabs []DocTab
	if len(d.Tabs) == 0 && d.Body != nil {
		blocks = docsBlocks("", d.Body.Content, d.Lists, d.InlineObjects)
	}
	var walk func([]*docs.Tab)
	walk = func(ts []*docs.Tab) {
		for _, t := range ts {
			if t == nil {
				continue
			}
			if dt := t.DocumentTab; dt != nil && dt.Body != nil {
				var tab DocTab
				if tp := t.TabProperties; tp != nil {
					tab = DocTab{ID: tp.TabID, Title: tp.Title, Index: int(tp.Index)}
				}
				if tab.ID != "" || tab.Title != "" {
					tabs = append(tabs, tab)
				}
				blocks = append(blocks, docsBlocks(tab.ID, dt.Body.Content, dt.Lists, dt.InlineObjects)...)
			}
			walk(t.ChildTabs)
		}
	}
	walk(d.Tabs)
	return newRichDocument(virtualPath, mediaType, blocks, tabs), nil
}

// docsBlocks is the blocks of the structural elements of one tab: a table
// as its TSV, a paragraph as a heading, list item or paragraph, and the
// images it holds.
func docsBlocks(tabID string, content []*docs.StructuralElement, lists map[string]docs.List, objs map[string]docs.InlineObject) []Block {
	attrs := func() map[string]string {
		if tabID == "" {
			return map[string]string{}
		}
		return map[string]string{"tab_id": tabID}
	}
	var out []Block
	for _, el := range content {
		switch {
		case el == nil:
		case el.Table != nil:
			text, rows, cols := docsTable(el.Table)
			b := Block{Kind: BlockKindTable, Text: text, Style: StyleMeta{Attributes: attrs()}}
			b.Style.Attributes["rows"] = strconv.Itoa(rows)
			b.Style.Attributes["cols"] = strconv.Itoa(cols)
			out = append(out, b)
		case el.Paragraph != nil:
			out = append(out, docsParagraph(el.Paragraph, attrs, lists, objs)...)
		}
	}
	return out
}

// docsTable is a table as TSV (the first paragraph of each cell), and its
// rows and widest row.
func docsTable(t *docs.Table) (text string, rows, cols int) {
	var grid [][]string
	for r, row := range t.TableRows {
		if row == nil {
			continue
		}
		for c, cell := range row.TableCells {
			if cell == nil {
				continue
			}
			first := ""
			for _, el := range cell.Content {
				if el != nil && el.Paragraph != nil {
					first = docsParagraphText(el.Paragraph)
					break
				}
			}
			for len(grid) <= r {
				grid = append(grid, nil)
			}
			for len(grid[r]) <= c {
				grid[r] = append(grid[r], "")
			}
			grid[r][c] = sanitizeCell(first)
			cols = max(cols, c+1)
		}
	}
	return encodeTSV(grid), len(grid), cols
}

// docsParagraph is a paragraph's block and then its images, or only its
// images when it has no text.
func docsParagraph(p *docs.Paragraph, attrs func() map[string]string, lists map[string]docs.List, objs map[string]docs.InlineObject) []Block {
	text := docsParagraphText(p)
	var images []Block
	for _, e := range p.Elements {
		if e == nil || e.InlineObjectElement == nil {
			continue
		}
		img := Block{Kind: BlockKindImage, Style: StyleMeta{Attributes: attrs()}}
		img.Style.Attributes["object_id"] = e.InlineObjectElement.InlineObjectID
		if p := objs[e.InlineObjectElement.InlineObjectID].InlineObjectProperties; p != nil && p.EmbeddedObject != nil && p.EmbeddedObject.ImageProperties != nil {
			img.Text = p.EmbeddedObject.Title
			if uri := p.EmbeddedObject.ImageProperties.ContentURI; strings.HasPrefix(uri, "http://") || strings.HasPrefix(uri, "https://") {
				img.Style.Attributes["content_uri"] = uri
			}
		}
		images = append(images, img)
	}
	if len(images) > 0 && strings.TrimSpace(text) == "" {
		return images
	}
	b := Block{Kind: BlockKindParagraph, Text: text, Style: StyleMeta{Attributes: attrs()}}
	named := ""
	if p.ParagraphStyle != nil {
		named = p.ParagraphStyle.NamedStyleType
	}
	switch {
	case p.Bullet != nil:
		nesting := int(p.Bullet.NestingLevel)
		b.Kind, b.Style.Level = BlockKindListItem, nesting+1
		b.Style.Attributes["list_id"] = p.Bullet.ListID
		b.Style.Attributes["list_type"] = "ul"
		var levels []*docs.NestingLevel
		if lp := lists[p.Bullet.ListID].ListProperties; lp != nil {
			levels = lp.NestingLevels
		}
		ordered := func(i int) bool { return i < len(levels) && levels[i] != nil && glyphOrdered(levels[i].GlyphType) }
		if ordered(nesting) || ordered(0) {
			b.Style.Attributes["list_type"] = "ol"
		}
	case strings.HasPrefix(named, "HEADING_"):
		n, _ := strconv.Atoi(strings.TrimPrefix(named, "HEADING_"))
		b.Kind, b.Style.Level = BlockKindHeading, min(max(n, 1), 6)
	}
	return append([]Block{b}, images...)
}

func glyphOrdered(glyphType string) bool {
	u := strings.ToUpper(glyphType)
	return strings.Contains(u, "DECIMAL") || strings.Contains(u, "ALPHA") || strings.Contains(u, "ROMAN")
}

// docsParagraphText is the text of p's runs with their inline marks. A
// heading's bold is its style, not a mark.
func docsParagraphText(p *docs.Paragraph) string {
	heading := p.ParagraphStyle != nil && strings.HasPrefix(p.ParagraphStyle.NamedStyleType, "HEADING_")
	var runs []Run
	for _, e := range p.Elements {
		if e == nil || e.TextRun == nil {
			continue
		}
		text := strings.TrimSuffix(e.TextRun.Content, "\n")
		if text == "" {
			continue
		}
		marks := map[string]string{}
		if st := e.TextRun.TextStyle; st != nil {
			if st.Bold && !heading {
				marks[MarkBold] = "true"
			}
			if st.Italic {
				marks[MarkItalic] = "true"
			}
			if st.Strikethrough {
				marks[MarkStrike] = "true"
			}
			if st.Link != nil && st.Link.URL != "" {
				marks[MarkHref] = st.Link.URL
			}
		}
		runs = append(runs, Run{Text: text, Marks: marks})
	}
	if len(runs) == 0 {
		return ""
	}
	return FormatInline(mergeRuns(runs))
}
