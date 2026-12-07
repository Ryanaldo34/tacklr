package vfs

import (
	"html"
	"strconv"
	"strings"
)

// Run is a run of text with its marks. Href links it.
type Run struct {
	Text                 string
	Bold, Italic, Strike bool
	Href                 string
}

// Paragraph is a block of runs: a heading when Heading is 1 to 6, else a
// list item at depth List (1 is the outermost; Ordered numbers it), else a
// plain paragraph.
type Paragraph struct {
	Heading, List int
	Ordered       bool
	Runs          []Run
}

// RichText builds the HTML that a rich document (Word, a Google Doc) reads
// as: its sections, headings, paragraphs, lists, tables and images, with
// bold, italic, struck and linked runs.
type RichText struct {
	b       strings.Builder
	lists   []string
	section bool
}

// Section starts a section of the document (a Google Doc's tab) under its
// title.
func (w *RichText) Section(title string) {
	w.closeLists(0)
	if w.section {
		w.b.WriteString("</section>\n")
	}
	w.section = true
	w.b.WriteString(`<section><h1 class="tab">` + html.EscapeString(title) + "</h1>\n")
}

// Paragraph writes p.
func (w *RichText) Paragraph(p Paragraph) {
	switch {
	case p.Heading > 0:
		w.closeLists(0)
		w.element("h"+strconv.Itoa(min(p.Heading, 6)), p.Runs)
	case p.List > 0:
		tag := "ul"
		if p.Ordered {
			tag = "ol"
		}
		w.closeLists(p.List)
		if len(w.lists) == p.List && w.lists[p.List-1] != tag {
			w.closeLists(p.List - 1)
		}
		for len(w.lists) < p.List {
			w.b.WriteString("<" + tag + ">\n")
			w.lists = append(w.lists, tag)
		}
		w.element("li", p.Runs)
	default:
		w.closeLists(0)
		w.element("p", p.Runs)
	}
}

// Table writes rows of cells, each cell its runs.
func (w *RichText) Table(rows [][][]Run) {
	w.closeLists(0)
	w.b.WriteString("<table>")
	for _, row := range rows {
		w.b.WriteString("<tr>")
		for _, cell := range row {
			w.element("td", cell)
		}
		w.b.WriteString("</tr>")
	}
	w.b.WriteString("</table>\n")
}

// Image writes an image with its alt text and the URL of its source.
func (w *RichText) Image(alt, src string) {
	w.closeLists(0)
	w.b.WriteString(`<img alt="` + html.EscapeString(alt) + `" src="` + html.EscapeString(src) + "\">\n")
}

// String is the document's HTML.
func (w *RichText) String() string {
	w.closeLists(0)
	if w.section {
		w.b.WriteString("</section>\n")
		w.section = false
	}
	return "<html><body>\n" + w.b.String() + "</body></html>"
}

// closeLists closes the lists deeper than depth.
func (w *RichText) closeLists(depth int) {
	for len(w.lists) > depth {
		w.b.WriteString("</" + w.lists[len(w.lists)-1] + ">\n")
		w.lists = w.lists[:len(w.lists)-1]
	}
}

// element writes runs in the element tag. A table cell stays on its row's
// line.
func (w *RichText) element(tag string, runs []Run) {
	w.b.WriteString("<" + tag + ">")
	for _, r := range runs {
		open, end := "", ""
		for _, m := range []struct {
			on       bool
			start, s string
		}{
			{r.Href != "", `<a href="` + html.EscapeString(r.Href) + `">`, "</a>"},
			{r.Strike, "<s>", "</s>"},
			{r.Bold, "<strong>", "</strong>"},
			{r.Italic, "<em>", "</em>"},
		} {
			if m.on {
				open, end = open+m.start, m.s+end
			}
		}
		w.b.WriteString(open + html.EscapeString(r.Text) + end)
	}
	w.b.WriteString("</" + tag + ">")
	if tag != "td" {
		w.b.WriteByte('\n')
	}
}
