package vfs

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
)

// docsCodec decodes the JSON of the Docs API (documents.get with every
// tab) to the HTML of a rich document: a section for each tab when it has
// more than one, under its title or else its id.
type docsCodec struct{}

func (docsCodec) MediaTypes() []string { return []string{mimeGoogleDocument} }

func (docsCodec) Decode(_ context.Context, data []byte) (string, error) {
	var d struct{ Tabs []docsTab }
	if err := json.Unmarshal(data, &d); err != nil {
		return "", err
	}
	var tabs []docsTab
	var flatten func([]docsTab)
	flatten = func(ts []docsTab) {
		for _, t := range ts {
			tabs = append(tabs, t)
			flatten(t.ChildTabs)
		}
	}
	flatten(d.Tabs)
	var w RichText
	for _, t := range tabs {
		if len(tabs) > 1 {
			w.Section(cmp.Or(t.TabProperties.Title, t.TabProperties.TabID))
		}
		t.DocumentTab.write(&w)
	}
	return w.String(), nil
}

// docsTab is a tab of a document and its child tabs.
type docsTab struct {
	TabProperties struct{ Title, TabID string }
	DocumentTab   docsBody
	ChildTabs     []docsTab
}

// docsBody is the content of a tab, with the lists and images its
// paragraphs name.
type docsBody struct {
	Body  struct{ Content []docsElement }
	Lists map[string]struct {
		ListProperties struct{ NestingLevels []struct{ GlyphType string } }
	}
	InlineObjects map[string]struct {
		InlineObjectProperties struct {
			EmbeddedObject struct {
				Title           string
				ImageProperties struct{ ContentURI string }
			}
		}
	}
}

// docsElement is a paragraph or a table.
type docsElement struct {
	Paragraph *docsParagraph
	Table     *struct {
		TableRows []struct {
			TableCells []struct{ Content []docsElement }
		}
	}
}

// docsParagraph is a paragraph's text runs and images, its named style
// and the list it is an item of.
type docsParagraph struct {
	Elements []struct {
		TextRun *struct {
			Content   string
			TextStyle struct {
				Bold, Italic, Strikethrough bool
				Link                        struct{ URL string }
			}
		}
		InlineObjectElement *struct{ InlineObjectID string }
	}
	ParagraphStyle struct{ NamedStyleType string }
	Bullet         *struct {
		ListID       string
		NestingLevel int
	}
}

// write writes the tab's content: a table with the first paragraph of
// each cell, and a paragraph as a heading, a list item or a paragraph,
// then its images.
func (b docsBody) write(w *RichText) {
	for _, el := range b.Body.Content {
		switch {
		case el.Table != nil:
			rows := make([][][]Run, len(el.Table.TableRows))
			for r, row := range el.Table.TableRows {
				rows[r] = make([][]Run, len(row.TableCells))
				for c, cell := range row.TableCells {
					if i := slices.IndexFunc(cell.Content, func(e docsElement) bool { return e.Paragraph != nil }); i >= 0 {
						rows[r][c] = cell.Content[i].Paragraph.runs(false)
					}
				}
			}
			w.Table(rows)
		case el.Paragraph != nil:
			b.paragraph(w, el.Paragraph)
		}
	}
}

// paragraph writes p, a list item numbered when the glyph of its level
// counts, and then its images.
func (b docsBody) paragraph(w *RichText, p *docsParagraph) {
	level, heading := strings.CutPrefix(p.ParagraphStyle.NamedStyleType, "HEADING_")
	out := Paragraph{Runs: p.runs(heading)}
	switch {
	case p.Bullet != nil:
		out.List = p.Bullet.NestingLevel + 1
		levels := b.Lists[p.Bullet.ListID].ListProperties.NestingLevels
		if n := p.Bullet.NestingLevel; n >= 0 && n < len(levels) {
			g := levels[n].GlyphType
			out.Ordered = strings.Contains(g, "DECIMAL") || strings.Contains(g, "ALPHA") || strings.Contains(g, "ROMAN")
		}
	case heading:
		out.Heading, _ = strconv.Atoi(level)
	}
	if len(out.Runs) > 0 {
		w.Paragraph(out)
	}
	for _, e := range p.Elements {
		if e.InlineObjectElement != nil {
			obj := b.InlineObjects[e.InlineObjectElement.InlineObjectID].InlineObjectProperties.EmbeddedObject
			w.Image(obj.Title, obj.ImageProperties.ContentURI)
		}
	}
}

// runs is the text runs of p with their marks. A heading's bold is its
// style, not a mark.
func (p *docsParagraph) runs(heading bool) []Run {
	var out []Run
	for _, e := range p.Elements {
		if e.TextRun == nil || strings.TrimSuffix(e.TextRun.Content, "\n") == "" {
			continue
		}
		st := e.TextRun.TextStyle
		out = append(out, Run{
			Text:   strings.TrimSuffix(e.TextRun.Content, "\n"),
			Bold:   st.Bold && !heading,
			Italic: st.Italic,
			Strike: st.Strikethrough,
			Href:   st.Link.URL,
		})
	}
	return out
}
