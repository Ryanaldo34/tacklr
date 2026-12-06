package vfs

import (
	"cmp"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/google/sheets"
)

// decodeSheetsJSON is the sheets and named ranges of a spreadsheets.get
// reply with grid data.
func decodeSheetsJSON(data []byte) ([]Sheet, []NamedRange, error) {
	var book sheets.Spreadsheet
	if err := json.Unmarshal(data, &book); err != nil {
		return nil, nil, err
	}
	var out []Sheet
	for i, sh := range book.Sheets {
		if sh == nil || sh.Properties == nil {
			continue
		}
		item := Sheet{
			ID:    strconv.FormatInt(sh.Properties.SheetID, 10),
			Title: sh.Properties.Title,
			Index: cmp.Or(int(sh.Properties.Index), i),
		}
		if err := fillSheetGrid(&item, sh.Data); err != nil {
			return nil, nil, err
		}
		out = append(out, item)
	}
	var named []NamedRange
	for _, nr := range book.NamedRanges {
		if nr == nil {
			continue
		}
		n := NamedRange{Name: nr.Name}
		if nr.Range != nil {
			n.SheetID = strconv.FormatInt(nr.Range.SheetID, 10)
			n.A1 = gridRangeA1(nr.Range)
		}
		named = append(named, n)
	}
	return out, named, nil
}

// fillSheetGrid lays the grid data blocks of one sheet into sh.Cells.
func fillSheetGrid(sh *Sheet, data []*sheets.GridData) error {
	type origin struct {
		gd     *sheets.GridData
		sr, sc int
	}
	blocks := make([]origin, 0, len(data))
	rows, cols := 0, 0
	for _, gd := range data {
		if gd == nil {
			continue
		}
		sr, sc, err := gridOrigin(gd.StartRow, gd.StartColumn)
		if err != nil {
			return err
		}
		blocks = append(blocks, origin{gd, sr, sc})
		rows = max(rows, sr+len(gd.RowData))
		for _, rd := range gd.RowData {
			n := sc
			if rd != nil {
				n += len(rd.Values)
			}
			cols = max(cols, n)
		}
	}
	if rows == 0 || cols == 0 {
		return nil
	}
	if cols > MaxSheetCells || rows > MaxSheetCells/cols {
		return fmt.Errorf("%w (max %d cells)", ErrTooLarge, MaxSheetCells)
	}
	grid := make([][]Cell, rows)
	for r := range grid {
		grid[r] = make([]Cell, cols)
	}
	for _, b := range blocks {
		gd, sr, sc := b.gd, b.sr, b.sc
		for i, rd := range gd.RowData {
			if rd == nil {
				continue
			}
			for j, cd := range rd.Values {
				if cd == nil {
					continue
				}
				grid[sr+i][sc+j] = gridCell(cd)
			}
		}
	}
	sh.Cells = grid
	trimSheet(sh)
	return nil
}

func gridCell(cd *sheets.CellData) Cell {
	c := Cell{Value: cd.FormattedValue, Input: extendedInput(cd.UserEnteredValue)}
	if c.Input == "" {
		c.Input = c.Value
	}
	return c
}

func extendedInput(v *sheets.ExtendedValue) string {
	if v == nil {
		return ""
	}
	if v.FormulaValue != nil {
		s := *v.FormulaValue
		if s != "" && !strings.HasPrefix(s, "=") {
			s = "=" + s
		}
		return s
	}
	if v.StringValue != nil {
		return *v.StringValue
	}
	if v.NumberValue != nil {
		return numberString(*v.NumberValue)
	}
	if v.BoolValue != nil {
		return strings.ToUpper(strconv.FormatBool(*v.BoolValue))
	}
	return ""
}

func gridOrigin(startRow, startCol int64) (row, col int, err error) {
	if startRow < 0 || startCol < 0 || startRow > int64(MaxSheetCells) || startCol > int64(MaxSheetCells) {
		return 0, 0, fmt.Errorf("%w (max %d cells)", ErrTooLarge, MaxSheetCells)
	}
	return int(startRow), int(startCol), nil
}

// numberString is a number cell input: an integer has no fraction.
func numberString(x float64) string {
	if x == float64(int64(x)) {
		return strconv.FormatInt(int64(x), 10)
	}
	return strconv.FormatFloat(x, 'f', -1, 64)
}

func gridRangeA1(r *sheets.GridRange) string {
	r1 := int(r.StartRowIndex) + 1
	c1 := int(r.StartColumnIndex) + 1
	r2 := int(r.EndRowIndex)
	c2 := int(r.EndColumnIndex)
	if r2 < r1 {
		r2 = r1
	}
	if c2 < c1 {
		c2 = c1
	}
	return FormatA1(r1, c1) + ":" + FormatA1(r2, c2)
}
