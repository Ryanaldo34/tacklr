// Package sheets is the Sheets v4 JSON the vfs adapter reads.
package sheets

// Spreadsheet is spreadsheets.get with grid data.
type Spreadsheet struct {
	Sheets      []*Sheet      `json:"sheets,omitempty"`
	NamedRanges []*NamedRange `json:"namedRanges,omitempty"`
}

// Sheet is one tab: its properties and cells.
type Sheet struct {
	Properties *SheetProperties `json:"properties,omitempty"`
	Data       []*GridData      `json:"data,omitempty"`
}

// SheetProperties names a sheet.
type SheetProperties struct {
	SheetID int64  `json:"sheetId,omitempty"`
	Title   string `json:"title,omitempty"`
	Index   int64  `json:"index,omitempty"`
}

// GridRange is a half-open block of cells on a sheet.
type GridRange struct {
	SheetID          int64 `json:"sheetId,omitempty"`
	StartRowIndex    int64 `json:"startRowIndex,omitempty"`
	EndRowIndex      int64 `json:"endRowIndex,omitempty"`
	StartColumnIndex int64 `json:"startColumnIndex,omitempty"`
	EndColumnIndex   int64 `json:"endColumnIndex,omitempty"`
}

// NamedRange is a named block of cells.
type NamedRange struct {
	Name  string     `json:"name,omitempty"`
	Range *GridRange `json:"range,omitempty"`
}

// GridData is cells from a start row and column.
type GridData struct {
	StartRow    int64      `json:"startRow,omitempty"`
	StartColumn int64      `json:"startColumn,omitempty"`
	RowData     []*RowData `json:"rowData,omitempty"`
}

// RowData is one row's cells.
type RowData struct {
	Values []*CellData `json:"values,omitempty"`
}

// CellData is one cell: what the user entered and how it shows.
type CellData struct {
	UserEnteredValue *ExtendedValue `json:"userEnteredValue,omitempty"`
	FormattedValue   string         `json:"formattedValue,omitempty"`
}

// ExtendedValue is a cell input; one field is set.
type ExtendedValue struct {
	FormulaValue *string  `json:"formulaValue,omitempty"`
	StringValue  *string  `json:"stringValue,omitempty"`
	NumberValue  *float64 `json:"numberValue,omitempty"`
	BoolValue    *bool    `json:"boolValue,omitempty"`
}
