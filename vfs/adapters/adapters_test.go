package adapters

import (
	"archive/zip"
	"bytes"
	"errors"
	"hash/crc32"
	"io"
	"maps"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs"
)

// zipOf is a zip archive with one part.
func zipOf(t *testing.T, name, body string) []byte {
	t.Helper()
	return rawZip(t, rawPart{name: name, body: body})
}

// rawPart is one stored part of a zip that rawZip writes. A zero size or
// crc is the true one.
type rawPart struct {
	name, body string
	method     uint16
	size       uint64
	crc        uint32
}

// rawZip is a zip archive of stored parts, in order.
func rawZip(t *testing.T, parts ...rawPart) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, p := range parts {
		h := &zip.FileHeader{Name: p.name, Method: p.method, CRC32: p.crc, CompressedSize64: uint64(len(p.body)), UncompressedSize64: p.size}
		if h.UncompressedSize64 == 0 {
			h.UncompressedSize64 = uint64(len(p.body))
		}
		if h.CRC32 == 0 {
			h.CRC32 = crc32.ChecksumIEEE([]byte(p.body))
		}
		w, err := zw.CreateRaw(h)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(w, p.body); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// TestDOCX_readsHeadingsListsAndMarksAndRefusesBadPackages: a Word
// heading, its run marks, a list item, a paragraph and a bold run read as
// HTML, and text outside a run does not. Bytes that are not a zip, a part
// with an unknown method, a bad checksum or a size past the cap, and a
// part that is not XML fail.
func TestDOCX_readsHeadingsListsAndMarksAndRefusesBadPackages(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	input := zipOf(t, "word/document.xml", `<w:document xmlns:w="x"><w:body>
<w:p><w:pPr><w:pStyle w:val="Heading2"/></w:pPr><w:r><w:rPr><w:i/><w:u/><w:strike/></w:rPr><w:t>Hi</w:t><w:tab/><w:br/></w:r></w:p>
<w:p><w:pPr><w:numPr/></w:pPr><w:r><w:t>Item</w:t></w:r></w:p>
<w:p></w:p>
<w:p><w:pPr><w:pStyle/></w:pPr><w:t>stray</w:t><w:r><w:t>Plain</w:t></w:r></w:p>
<w:p><w:r><w:rPr><w:b/></w:rPr><w:t>Bold</w:t></w:r></w:p>
</w:body></w:document>`)

	text, err := DOCX{}.Decode(ctx, input)

	want := "<html><body>\n<h2><s><em>Hi\t\n</em></s></h2>\n<ul>\n<li>Item</li>\n</ul>\n<p>Plain</p>\n<p><strong>Bold</strong></p>\n</body></html>"
	if err != nil || text != want {
		t.Fatalf("decode = %v\n%s\nwant\n%s", err, text, want)
	}
	for name, c := range map[string]struct {
		data []byte
		want error
	}{
		"bytes that are not a zip":          {[]byte("not-zip"), nil},
		"a document with an unknown method": {rawZip(t, rawPart{name: "word/document.xml", body: "<x/>", method: 99}), zip.ErrAlgorithm},
		"a document with a bad checksum":    {rawZip(t, rawPart{name: "word/document.xml", body: "<x/>", crc: 1}), zip.ErrChecksum},
		"a document past the cap":           {rawZip(t, rawPart{name: "word/document.xml", body: "<x/>", size: vfs.MaxReadFileBytes + 1}), vfs.ErrTooLarge},
		"a document that is not XML":        {zipOf(t, "word/document.xml", "<w:p><w:r><w:t>a<b></w:t></w:r></w:p>"), nil},
	} {
		if _, err := (DOCX{}).Decode(ctx, c.data); err == nil || c.want != nil && !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", name, err, c.want)
		}
	}
}

// budgetWorkbook is the parts of an Excel workbook of two sheets: Budget,
// with values, a formula and its computed value, a string with edge
// spaces and a value with no input, and Sheet2 with one string.
var budgetWorkbook = map[string]string{
	"xl/workbook.xml":            `<?xml version="1.0" encoding="UTF-8" standalone="yes"?><workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Budget" sheetId="1" r:id="rId1"/><sheet name="Sheet2" sheetId="2" r:id="rId2"/></sheets></workbook>`,
	"xl/_rels/workbook.xml.rels": `<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/><Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/><Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/sharedStrings" Target="sharedStrings.xml"/></Relationships>`,
	"xl/worksheets/sheet1.xml":   `<?xml version="1.0" encoding="UTF-8" standalone="yes"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="A1" t="s"><v>0</v></c><c r="B1"><v>42</v></c></row><row r="2"><c r="A2"><f>A1+1</f><v>43</v></c><c r="B2"><v>7</v></c></row><row r="3"><c r="A3" t="s"><v>0</v></c><c r="B3" t="s"><v>1</v></c><c r="C3" t="s"><v>2</v></c></row></sheetData></worksheet>`,
	"xl/worksheets/sheet2.xml":   `<?xml version="1.0" encoding="UTF-8" standalone="yes"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="A1" t="s"><v>3</v></c></row></sheetData></worksheet>`,
	"xl/sharedStrings.xml":       `<?xml version="1.0" encoding="UTF-8" standalone="yes"?><sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" count="4" uniqueCount="4"><si><t>Amount</t></si><si><t>computed</t></si><si><t xml:space="preserve"> edge </t></si><si><t>x</t></si></sst>`,
}

// TestMountSession_readsAWorkbookAsTextAndHTMLAsBytes: a mounted Excel
// workbook reads as its text, and HTML at a .html path or a path with no
// extension is HTML bytes.
func TestMountSession_readsAWorkbookAsTextAndHTMLAsBytes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ms, err := vfs.Tree(vfs.At("work", vfs.Local(t.TempDir()))).WithCodecs(Codecs()...)(ctx, "xlsx-read", vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}
	html := "<h1>x</h1>"
	for p, body := range map[string][]byte{
		"/workspace/work/Budget.xlsx": xlsxOf(t, budgetWorkbook),
		"/workspace/work/notes.html":  []byte(html),
		"/workspace/work/SPIKE":       []byte(html),
	} {
		if err := ms.Route(ctx, p).WriteFile(ctx, body); err != nil {
			t.Fatal(err)
		}
	}

	got, err := ms.Route(ctx, "/workspace/work/Budget.xlsx").ReadText(ctx)

	if want := "# Sheet: Budget\nAmount\t42\t\n=A1+1\t7\t\nAmount\tcomputed\t edge \n# Sheet: Sheet2\nx"; err != nil || got != want {
		t.Fatalf("workbook = %v\n%s\nwant\n%s", err, got, want)
	}
	for _, p := range []string{"/workspace/work/notes.html", "/workspace/work/SPIKE"} {
		st, statErr := ms.Route(ctx, p).Stat(ctx)
		data, readErr := ms.Route(ctx, p).ReadFile(ctx)
		if statErr != nil || st.MediaType != "text/html" || readErr != nil || string(data) != html {
			t.Fatalf("%s: Stat = %+v %v, read = %q %v", p, st, statErr, data, readErr)
		}
	}
}

// xlsxOf is a workbook zip with the given parts.
func xlsxOf(t *testing.T, parts map[string]string) []byte {
	t.Helper()
	raw := make([]rawPart, 0, len(parts))
	for _, name := range slices.Sorted(maps.Keys(parts)) {
		raw = append(raw, rawPart{name: name, body: parts[name]})
	}
	return rawZip(t, raw...)
}

const (
	xlsxWorkbook = `<workbook><sheets><sheet name="S" sheetId="1" r:id="rId1"/></sheets></workbook>`
	xlsxRels     = `<Relationships><Relationship Id="rId1" Target="worksheets/sheet1.xml"/></Relationships>`
)

// xlsxSheet is a workbook of one sheet "S" with sheet XML.
func xlsxSheet(t *testing.T, sheet string) []byte {
	t.Helper()
	return xlsxOf(t, map[string]string{"xl/workbook.xml": xlsxWorkbook, "xl/_rels/workbook.xml.rels": xlsxRels, "xl/worksheets/sheet1.xml": sheet})
}

// TestXLSX_readsWorkbookVariantsAndRefusesBadOnes: the Excel codec reads a
// workbook with no shared strings, inline strings, booleans and pretty
// XML, drops a cell with no reference or a range reference, and skips a
// sheet with no relationship. It refuses a part that is not XML, a part
// with an unknown method, and a cell past MaxSheetCells.
func TestXLSX_readsWorkbookVariantsAndRefusesBadOnes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		data    []byte
		want    string
		wantErr error
	}{
		{
			name: "inline strings, booleans and pretty XML",
			data: xlsxSheet(t, `<worksheet>
<sheetData>
<row r="1">
<c r="A1" t="inlineStr"><is><t>hi</t></is></c>
<c r="B1" t="b"><v>1</v></c>
<c r="C1" t="b"><v>0</v></c>
<c><v>no ref</v></c>
<c r="A1:B1"><v>range</v></c>
<c r="D1" t="s"><v>7</v></c>
</row>
</sheetData>
</worksheet>`),
			want: "# Sheet: S\nhi\tTRUE\tFALSE",
		},
		{
			name: "a sheet with no relationship",
			data: xlsxOf(t, map[string]string{
				"xl/workbook.xml":            `<workbook><sheets><sheet name="Gone" r:id="rX"/><sheet name="S" r:id="rId1"/></sheets></workbook>`,
				"xl/_rels/workbook.xml.rels": xlsxRels,
				"xl/worksheets/sheet1.xml":   `<worksheet><sheetData/></worksheet>`,
			}),
			want: "# Sheet: S",
		},
		{name: "a workbook that is not XML", data: xlsxOf(t, map[string]string{"xl/workbook.xml": "<a"})},
		{name: "a sheet that is not XML", data: xlsxSheet(t, "<a")},
		{name: "bytes that are not a zip", data: []byte("not-zip")},
		{name: "a part with an unknown method", data: rawZip(t, rawPart{name: "xl/workbook.xml", body: xlsxWorkbook, method: 99}), wantErr: zip.ErrAlgorithm},
		{name: "a cell past MaxSheetCells", data: xlsxSheet(t, `<worksheet><sheetData><row><c r="A200001"><v>1</v></c></row></sheetData></worksheet>`), wantErr: vfs.ErrTooLarge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			text, err := XLSX{}.Decode(t.Context(), tc.data)

			switch {
			case tc.want != "":
				if err != nil || text != tc.want {
					t.Fatalf("text = %q %v, want %q", text, err, tc.want)
				}
			case err == nil || tc.wantErr != nil && !errors.Is(err, tc.wantErr):
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}
