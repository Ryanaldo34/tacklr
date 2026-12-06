package vfs_test

import (
	"os"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs"
)

// TestSheetsCodec_readsTheSheetsAPIJSON: the Sheets codec reads a workbook
// from the Sheets API's JSON with its values, formulas and named ranges,
// and skips null entries.
func TestSheetsCodec_readsTheSheetsAPIJSON(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("testdata/sheets_get.json")
	if err != nil {
		t.Fatal(err)
	}

	doc, err := vfs.SheetsCodec{}.Decode(t.Context(), "/x", "", data)

	if err != nil {
		t.Fatal(err)
	}
	grid, _ := vfs.AsGrid(doc)
	sheets := grid.Sheets()
	if len(sheets) != 2 {
		t.Fatalf("sheets = %+v", sheets)
	}
	at := func(row, col int) vfs.Cell { return sheets[0].Cells[row-1][col-1] }
	b2 := at(2, 2)
	if b2.Input != "42" || b2.Value != "$42.00" {
		t.Fatalf("B2 = %+v", b2)
	}
	c1 := at(1, 3)
	if c1.Input != "TRUE" {
		t.Fatalf("bool C1 = %+v", c1)
	}
	d1 := at(1, 4)
	if d1.Input != "3.5" {
		t.Fatalf("number D1 = %+v", d1)
	}
	e1 := at(1, 5)
	if e1.Input != "42" {
		t.Fatalf("int E1 = %+v", e1)
	}
	f1 := at(1, 6)
	if f1.Input != "shown" || f1.Value != "shown" {
		t.Fatalf("formatted-only F1 = %+v", f1)
	}
	a3 := at(3, 1)
	if a3.Input != "=A1+1" {
		t.Fatalf("formula A3 = %+v", a3)
	}
	if d3, e3 := at(3, 4), at(3, 5); d3.Input != "#N/A" || e3.Input != "plain" {
		t.Fatalf("error value D3 = %+v, E3 = %+v", d3, e3)
	}
	if sheets[1].Title != "Empty" || sheets[1].Rows != 0 {
		t.Fatalf("empty sheet = %+v", sheets[1])
	}
	if named := grid.NamedRanges(); len(named) != 2 || named[0].Name != "Bare" || named[1].Name != "Total" || named[1].A1 != "B2:B2" {
		t.Fatalf("named = %+v", named)
	}
}
