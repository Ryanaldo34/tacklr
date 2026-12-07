package vfs

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// MaxSheetCells is the most cells the used ranges of a workbook's sheets
// hold together, so a cell far from the others cannot blow its text up.
const MaxSheetCells = 200_000

// Cell is one cell of a sheet at its 0-based Row and Col: its Formula
// when it has one (with or without the leading "="), and the Value it
// shows.
type Cell struct {
	Row, Col       int
	Formula, Value string
}

// Sheet is one sheet of a workbook: its title and its cells, in any order.
type Sheet struct {
	Title string
	Cells []Cell
}

// toolCellEscaper escapes the tabs, line breaks and backslashes of a cell.
var toolCellEscaper = strings.NewReplacer(`\`, `\\`, "\t", `\t`, "\n", `\n`, "\r", `\r`)

// WorkbookText is the text a workbook reads as: for each sheet a
// "# Sheet: <title>" line, then a line for each row of its used range
// with its cells separated by tabs, a formula as it was entered and any
// other cell as it shows, with tabs, line breaks and backslashes escaped.
// A workbook whose used ranges hold more than MaxSheetCells cells is
// ErrTooLarge.
func WorkbookText(book []Sheet) (string, error) {
	type size struct{ rows, cols int }
	used := make([]size, len(book))
	total := 0
	for i, sh := range book {
		for _, c := range sh.Cells {
			if c.Formula != "" || c.Value != "" {
				used[i] = size{max(used[i].rows, c.Row+1), max(used[i].cols, c.Col+1)}
			}
		}
		if used[i].cols > 0 && used[i].rows > (MaxSheetCells-total)/used[i].cols {
			return "", fmt.Errorf("%w (max %d cells)", ErrTooLarge, MaxSheetCells)
		}
		total += used[i].rows * used[i].cols
	}
	var b strings.Builder
	for i, sh := range book {
		rows, cols := used[i].rows, used[i].cols
		grid := make([]string, rows*cols)
		for _, c := range sh.Cells {
			if c.Row < 0 || c.Row >= rows || c.Col < 0 || c.Col >= cols {
				continue
			}
			grid[c.Row*cols+c.Col] = c.Value
			if c.Formula != "" {
				grid[c.Row*cols+c.Col] = "=" + strings.TrimPrefix(c.Formula, "=")
			}
		}
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString("# Sheet: " + sh.Title)
		for r := range rows {
			b.WriteByte('\n')
			for c, cell := range grid[r*cols : (r+1)*cols] {
				if c > 0 {
					b.WriteByte('\t')
				}
				_, _ = toolCellEscaper.WriteString(&b, cell)
			}
		}
	}
	return b.String(), nil
}

// sheetsCodec decodes the JSON of the Sheets API (spreadsheets.get with
// grid data) to the text of its workbook.
type sheetsCodec struct{}

func (sheetsCodec) MediaTypes() []string { return []string{mimeGoogleSpreadsheet} }

func (sheetsCodec) Decode(_ context.Context, data []byte) (string, error) {
	var book struct {
		Sheets []struct {
			Properties struct{ Title string }
			Data       []struct {
				StartRow, StartColumn int
				RowData               []struct {
					Values []struct {
						UserEnteredValue struct{ FormulaValue string }
						FormattedValue   string
					}
				}
			}
		}
	}
	if err := json.Unmarshal(data, &book); err != nil {
		return "", err
	}
	out := make([]Sheet, len(book.Sheets))
	for i, sh := range book.Sheets {
		out[i].Title = sh.Properties.Title
		for _, gd := range sh.Data {
			for r, row := range gd.RowData {
				for c, cd := range row.Values {
					out[i].Cells = append(out[i].Cells, Cell{Row: gd.StartRow + r, Col: gd.StartColumn + c, Formula: cd.UserEnteredValue.FormulaValue, Value: cd.FormattedValue})
				}
			}
		}
	}
	return WorkbookText(out)
}
