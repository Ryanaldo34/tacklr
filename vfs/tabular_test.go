package vfs

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/google/sheets"
)

func twoSheetBudget() *IR {
	long := strings.Repeat("Hdr", 40)
	d, err := NewTabularDocument("/contracts/Budget", mimeGoogleSpreadsheet, []Sheet{
		{
			ID: "1", Title: "Budget", Index: 0,
			Cells: [][]Cell{
				{{Input: "Date"}, {Input: "Amount"}, {Input: "Note"}, {Input: long}},
				{{Input: "2026-01-01"}, {Input: "42"}, {Input: "ok\tline\nend"}, {Input: "a\\b"}},
				{{Input: "=A1+1"}, {Value: "43"}},
			},
		},
		{
			ID: "2", Title: "Q1 Budget", Index: 1,
			Cells: [][]Cell{
				{{Input: "Hello"}, {Input: "World"}},
			},
		},
		{
			ID: "3", Title: "Budget", Index: 2,
			Cells: [][]Cell{{{Input: "dup"}}},
		},
	}, []NamedRange{{Name: "Total", SheetID: "1", A1: "B2"}})
	if err != nil {
		panic(err)
	}
	return d
}

// TestGrid_projectsSheetsAsBlocksAndEscapedText: a grid has one block per
// sheet (a long header preview is cut, a repeated title gets a suffix)
// that spans the sheet's lines of its text, and its text escapes tabs,
// newlines and backslashes in cells.
func TestGrid_projectsSheetsAsBlocksAndEscapedText(t *testing.T) {
	t.Parallel()
	d := twoSheetBudget()

	blocks := d.Blocks()

	if len(blocks) != 3 || blocks[0].Kind != BlockKindSheet || blocks[0].ID != "budget" ||
		blocks[1].ID != "q1-budget" || blocks[2].ID != "budget-2" {
		t.Fatalf("blocks = %+v", blocks)
	}
	if !strings.Contains(blocks[0].Text, "…") {
		t.Fatalf("preview must truncate long header: %q", blocks[0].Text)
	}
	if span := blocks[1].Style.Span; d.Text()[span.Start:span.End] != "# Sheet: Q1 Budget\nHello\tWorld" || span.StartLine != 5 || span.EndLine != 7 {
		t.Fatalf("span of Q1 Budget = %+v", span)
	}
	if text := d.Text(); !strings.Contains(text, `ok\tline\nend`) || !strings.Contains(text, `a\\b`) || !strings.Contains(text, "=A1+1") {
		t.Fatalf("text = %q, want escaped cells and the formula", text)
	}
	if d.LineCount() != strings.Count(d.Text(), "\n")+1 {
		t.Fatalf("LineCount = %d of %q", d.LineCount(), d.Text())
	}
}

// TestNewTabularDocument_trimsAndCopiesItsSheets: a grid keeps a copy of
// the sheets it is given, trims empty trailing cells, escapes a carriage
// return, and refuses sheets with more cells than MaxSheetCells.
func TestNewTabularDocument_trimsAndCopiesItsSheets(t *testing.T) {
	t.Parallel()
	border := &CellBorder{Style: "thin"}
	sheets := []Sheet{{Title: "Wide", Cells: [][]Cell{
		{{Input: "x\ry", Format: CellFormat{Border: border}}, {}},
	}}}
	wide := []Sheet{{Title: "Huge", Cells: [][]Cell{make([]Cell, MaxSheetCells+1)}}}
	wide[0].Cells[0][MaxSheetCells].Input = "last"

	d, err := NewTabularDocument("/Wide", "", sheets, nil)
	border.Style = "thick"
	_, hugeErr := NewTabularDocument("/Huge", "", wide, nil)

	if err != nil {
		t.Fatal(err)
	}
	g, _ := AsGrid(d)
	sh := g.Sheets()[0]
	if sh.Cols != 1 || len(sh.Cells[0]) != 1 || sh.Cells[0][0].Format.Border.Style != "thin" {
		t.Fatalf("sheet = %+v border=%+v, want one column and its own border", sh, sh.Cells[0][0].Format.Border)
	}
	if !strings.Contains(d.Text(), `x\ry`) {
		t.Fatalf("text = %q, want the carriage return escaped", d.Text())
	}
	if !errors.Is(hugeErr, ErrTooLarge) {
		t.Fatalf("a sheet over the cell cap = %v, want ErrTooLarge", hugeErr)
	}
}

// TestCellFormat_colorsAndString: colors parse from hex (bad hex is none),
// and String lists each set field and each field a Sheets read set off (a
// zero format is empty, an unknown border style is thin).
func TestCellFormat_colorsAndString(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"nope":     "",
		"zzzzzz":   "",
		"#AABBCC":  "#aabbcc",
		"FF112233": "#112233",
	} {
		if got := HexColor(in); got != want {
			t.Fatalf("color of %q = %q, want %q", in, got, want)
		}
	}
	normalized := CellFormat{Wrap: "WRAP", Align: "LEFT", Border: &CellBorder{}}
	normalized.Normalize()
	odd := CellFormat{Wrap: "sideways", VAlign: "TOP", Border: &CellBorder{Style: "Thick", Edges: "top"}}
	odd.Normalize()
	bare := CellFormat{Align: "middle"}
	bare.Normalize()
	off := cellFormatFromSheets(&sheets.CellFormat{
		TextFormat: &sheets.TextFormat{},
		Borders:    &sheets.Borders{Left: &sheets.Border{Style: "DOTTED"}},
	})
	for _, tc := range []struct {
		format CellFormat
		want   string
	}{
		{format: normalized, want: "align=left,wrap=wrap"},
		{format: odd, want: "valign=top,border=thick:top"},
		{format: bare, want: ""},
		{format: off, want: "bold=false,italic=false,strike=false,underline=false,border=dotted:left"},
		{format: CellFormat{}, want: ""},
		{
			format: CellFormat{
				Number: "0.00", Bold: true, Italic: true, Strike: true, Underline: true, Fill: "#ff0000", Color: "#00ff00",
				Align: "left", VAlign: "top", Wrap: "clip", Border: &CellBorder{Style: "wavy", Edges: "top", Color: "#000000"},
			},
			want: "number=0.00,bold,italic,strike,underline,fill=#ff0000,color=#00ff00,align=left,valign=top,wrap=clip,border=thin:top:#000000",
		},
	} {
		if got := tc.format.String(); got != tc.want {
			t.Fatalf("String = %q, want %q", got, tc.want)
		}
	}
}

// TestGrid_blocksOfUntitledAndEmptySheets: blocks of an untitled sheet use
// the slug "sheet", a header preview is cut at a cell edge, and an empty
// sheet has no preview.
func TestGrid_blocksOfUntitledAndEmptySheets(t *testing.T) {
	t.Parallel()
	solo, err := NewTabularDocument("/Solo", "", []Sheet{
		{Title: "!!!", Cells: [][]Cell{{{Input: strings.Repeat("h", headerPreview)}, {Input: "next"}}}},
		{Title: "Empty"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	var parts []string
	for _, b := range solo.Blocks() {
		parts = append(parts, b.ID+":"+b.Text)
	}

	if got, want := strings.Join(parts, "|"), "sheet:rows=1 cols=2 | "+strings.Repeat("h", headerPreview)+"…|empty:rows=0 cols=0"; got != want {
		t.Fatalf("blocks = %q, want %q", got, want)
	}
}

// TestParseA1_readsCellsAndRangesAndRefusesBadAddresses: A1 parses a cell
// and a lowercase range, and refuses a bad, empty, open-ended or inverted
// address. A column before A formats as the row alone.
func TestParseA1_readsCellsAndRangesAndRefusesBadAddresses(t *testing.T) {
	t.Parallel()
	for in, want := range map[string][4]int{"B2": {2, 2, 2, 2}, "a1:c3": {1, 1, 3, 3}} {
		r1, c1, r2, c2, err := ParseA1(in)
		if got := [4]int{r1, c1, r2, c2}; err != nil || got != want {
			t.Fatalf("ParseA1(%q) = %v err=%v, want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"1A", "", "A1:", "B2:A1", "A0"} {
		if _, _, _, _, err := ParseA1(in); !errors.Is(err, ErrInvalidA1) {
			t.Fatalf("ParseA1(%q) = %v, want ErrInvalidA1", in, err)
		}
	}
	if got := FormatA1(3, 0); got != "3" {
		t.Fatalf("FormatA1(3, 0) = %q", got)
	}
}

// TestSheetsCodec_decodeEdges: the Sheets codec refuses broken JSON, an
// ended context, and JSON of a grid that starts before its sheet or has
// more cells than MaxSheetCells.
func TestSheetsCodec_decodeEdges(t *testing.T) {
	t.Parallel()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	wide := `{"sheets": [{"properties": {"sheetId": 1}, "data": [{"rowData": [{"values": [` + strings.Repeat(`{},`, MaxSheetCells) + `{}]}]}]}]}`
	for name, c := range map[string]struct {
		ctx  context.Context
		data string
		want error
	}{
		"broken JSON":              {t.Context(), `{"sheets": [}`, nil},
		"an ended context":         {canceled, `{}`, context.Canceled},
		"a grid before its sheet":  {t.Context(), `{"sheets": [{"properties": {"sheetId": 1}, "data": [{"startRow": -1}]}]}`, ErrTooLarge},
		"a grid over the cell cap": {t.Context(), wide, ErrTooLarge},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := SheetsCodec{}.Decode(c.ctx, "/x", mimeGoogleSpreadsheet, []byte(c.data))

			if err == nil || c.want != nil && !errors.Is(err, c.want) {
				t.Fatalf("err = %v, want %v", err, c.want)
			}
		})
	}
}
