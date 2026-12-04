package vfs_test

import (
	"archive/zip"
	"bytes"
	"cmp"
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs"
)

// docsZip is a zip of these entries; a name that ends in "/" is a folder.
// Method 99 is a compression that zip does not know.
func docsZip(t *testing.T, method uint16, entries ...string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, name := range entries {
		h := &zip.FileHeader{Name: name, Method: method}
		create := zw.CreateHeader
		if method == 99 {
			create = zw.CreateRaw
		}
		w, err := create(h)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasSuffix(name, "/") {
			_, _ = w.Write([]byte("<p>" + name + "</p>"))
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// The Docs codec reads the blocks of Google Docs HTML: a frameset page
// with no body, scripts and styles it skips, a list item with no list,
// images outside a paragraph and in an empty or nested figure, comments
// in a paragraph, and tables that are empty, have short rows or cells with
// tabs and newlines. A zip export gives its index.html, else its HTML at
// the root before nested HTML, past folders. It reads the Docs API's JSON
// of a document without tabs, or with nothing. HTML nested deeper than the
// parser allows or not UTF-8, a zip that is cut, has no HTML or an entry
// that does not open, broken JSON and an ended context do not decode.
func TestDocsCodec_decodesGoogleDocsHTML(t *testing.T) {
	t.Parallel()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for name, c := range map[string]struct {
		data []byte
		want []string // kind:text:object_id per block; nil: an error
		ctx  context.Context
	}{
		"a frameset page":       {[]byte("<html><frameset></frameset></html>"), []string{}, nil},
		"script and style":      {[]byte("<body><script>s()</script><style>p{}</style><p>kept</p></body>"), []string{"paragraph:kept:"}, nil},
		"a bare list item":      {[]byte("<li>one</li>"), []string{"list_item:one:"}, nil},
		"a block image":         {[]byte(`<body><img src="https://img" alt="Pic"></body>`), []string{"image:Pic:img-html-1"}, nil},
		"figures":               {[]byte(`<figure><img data-object-id="kix.f" alt="Fig"></figure><figure></figure>`), []string{"image:Fig:kix.f", "image::img-html-1"}, nil},
		"inline comment":        {[]byte("<p>a<!-- note -->b<script>x</script></p>"), []string{"paragraph:ab:"}, nil},
		"tables":                {[]byte("<table></table><table><tr><td>a</td><td>b</td></tr><tr><td>c</td></tr></table>"), []string{"table:a\tb\nc\t:"}, nil},
		"a zip":                 {docsZip(t, zip.Deflate, "images/", "images/nested.html", "Doc.html"), []string{"paragraph:Doc.html:"}, nil},
		"deep HTML":             {[]byte(strings.Repeat("<div>", 600)), nil, nil},
		"an unknown zip method": {docsZip(t, 99, "index.html"), nil, nil},
		"cells with tabs":       {[]byte("<table><tr><td>A\tB</td><td>C\nD</td></tr></table>"), []string{"table:A B\tC D:"}, nil},
		"a zip with an index":   {docsZip(t, zip.Deflate, "a.html", "index.html"), []string{"paragraph:index.html:"}, nil},
		"a zip of nested HTML":  {docsZip(t, zip.Deflate, "nested/foo.html"), []string{"paragraph:nested/foo.html:"}, nil},
		"a zip with no HTML":    {docsZip(t, zip.Deflate, "readme.txt"), nil, nil},
		"a cut zip":             {[]byte("PK"), nil, nil},
		"bytes not UTF-8":       {[]byte("\xff\xfe not utf8"), nil, nil},
		"JSON without tabs":     {[]byte(`{"body": {"content": [{"paragraph": {"elements": [{"textRun": {"content": "Old\n"}}]}}]}}`), []string{"paragraph:Old:"}, nil},
		"empty JSON":            {[]byte(`{}`), []string{}, nil},
		"broken JSON":           {[]byte(`{"body": [}`), nil, nil},
		"an ended context":      {[]byte("<p>a</p>"), nil, canceled},
		"images in text":        {[]byte(`<p>a<br><img src="https://i" alt="In">b</p>`), []string{"paragraph:a\nb:", "image:In:img-html-1"}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			doc, err := vfs.DocsCodec{}.Decode(cmp.Or(c.ctx, t.Context()), "/x", "", c.data)
			if c.want == nil {
				if err == nil {
					t.Fatal("want an error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got := []string{}
			for _, b := range doc.(vfs.Structured).Blocks() {
				got = append(got, b.Kind+":"+b.PlainText()+":"+b.Style.Attributes["object_id"])
			}
			if strings.Join(got, "|") != strings.Join(c.want, "|") {
				t.Fatalf("blocks = %q, want %q", got, c.want)
			}
		})
	}
}

// TestDocsCodec_readsEveryTabOfTheDocsAPIJSON: the Docs codec reads the
// Docs API's JSON of a document with tabs: every tab and child tab (a tab
// with no title is named by its id), headings at levels 1 to 6, inline
// marks, ordered and bulleted lists, images with and without properties,
// and tables. Block IDs of a tab with a title start with its slug.
func TestDocsCodec_readsEveryTabOfTheDocsAPIJSON(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("testdata/docs_get_tabs.json")
	if err != nil {
		t.Fatal(err)
	}

	doc, err := vfs.DocsCodec{}.Decode(t.Context(), "/x", "", data)

	if err != nil {
		t.Fatal(err)
	}
	type got struct{ id, kind, text, attrs string }
	var blocks []got
	for _, b := range doc.(vfs.Structured).Blocks() {
		attrs := fmt.Sprint(b.Style.Level)
		for _, k := range []string{"tab_id", "list_type", "object_id", "content_uri", "rows", "cols"} {
			if v := b.Style.Attributes[k]; v != "" {
				attrs += " " + k + "=" + v
			}
		}
		blocks = append(blocks, got{b.ID, b.Kind, b.PlainText(), attrs})
	}
	want := []got{
		{"intro/intro", vfs.BlockKindHeading, "Intro", "1 tab_id=t.a"},
		{"intro/intro/deep", vfs.BlockKindHeading, "Deep", "6 tab_id=t.a"},
		{"intro/low", vfs.BlockKindHeading, "Low", "1 tab_id=t.a"},
		{"intro/p-1", vfs.BlockKindParagraph, "See x i and Maya", "0 tab_id=t.a"},
		{"kix.ol/1", vfs.BlockKindListItem, "a", "2 tab_id=t.a list_type=ol"},
		{"kix.ul/1", vfs.BlockKindListItem, "b", "1 tab_id=t.a list_type=ul"},
		{"img-kix.pic", vfs.BlockKindImage, "Chart", "0 tab_id=t.a object_id=kix.pic content_uri=https://img"},
		{"intro/p-2", vfs.BlockKindParagraph, "Fig", "0 tab_id=t.a"},
		{"img-kix.bare", vfs.BlockKindImage, "", "0 tab_id=t.a object_id=kix.bare"},
		{"intro/table-1", vfs.BlockKindTable, "\n\tCell\t", "0 tab_id=t.a rows=2 cols=3"},
		{"p-1", vfs.BlockKindParagraph, "Untitled", "0 tab_id=t.c"},
		{"appendix/p-1", vfs.BlockKindParagraph, "More", "0 tab_id=t.b"},
	}
	if !slices.Equal(blocks, want) {
		t.Fatalf("blocks =\n%v\nwant\n%v", blocks, want)
	}
	for _, part := range []string{
		"<strong>x</strong>", "<s><em>i</em></s>", `<a href="mailto:maya">Maya</a>`,
		`<h1 class="tacklr-tab">Appendix</h1>`, `<h1 class="tacklr-tab">t.c</h1>`, "<h6>Deep</h6>", "<ol>\n<li>a</li>",
	} {
		if !strings.Contains(doc.(vfs.Textual).Text(), part) {
			t.Fatalf("projection has no %q:\n%s", part, doc.(vfs.Textual).Text())
		}
	}
}
