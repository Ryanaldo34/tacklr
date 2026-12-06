package vfs

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

const (
	mimeGoogleSpreadsheet = "application/vnd.google-apps.spreadsheet"
	// MaxSheetCells is the hard cap on loaded cells in one workbook.
	MaxSheetCells = 200_000
	headerPreview = 80
)

// Cell is one grid value. Input is what the agent writes ("Acme", "42", "=A1+1").
// Value is the provider's formatted/computed text; empty when unknown.
type Cell struct {
	Input string
	Value string
}

func (c Cell) empty() bool { return c.Input == "" && c.Value == "" }

// Display is the agent-visible cell: formula if present, else formatted value.
func (c Cell) Display() string {
	if strings.HasPrefix(c.Input, "=") {
		return c.Input
	}
	if c.Value != "" {
		return c.Value
	}
	return c.Input
}

// NamedRange is a workbook named range.
type NamedRange struct {
	Name, SheetID, A1 string
}

// Sheet is one used rectangle. Cells[r][c] is 0-based; agent rows/cols are 1-based.
type Sheet struct {
	ID    string
	Title string
	Index int
	Rows  int
	Cols  int
	Cells [][]Cell
}

// gridBody is the spreadsheet representation (Sheets / Excel).
type gridBody struct {
	sheets []Sheet
	named  []NamedRange
	proj   string
	starts []int
}

// NewTabularDocument builds a grid checkout, trims trailing empty rows/cols, and
// rejects grids larger than MaxSheetCells.
func NewTabularDocument(path, mediaType string, sheets []Sheet, named []NamedRange) (*IR, error) {
	if mediaType == "" {
		mediaType = mimeGoogleSpreadsheet
	}
	cloned := make([]Sheet, len(sheets))
	for i, sh := range sheets {
		cloned[i] = cloneSheet(sh)
	}
	return adoptTabularDocument(path, mediaType, cloned, slices.Clone(named))
}

// adoptTabularDocument takes ownership of sheets and named (no clone).
func adoptTabularDocument(path, mediaType string, sheets []Sheet, named []NamedRange) (*IR, error) {
	n := 0
	for i := range sheets {
		trimSheet(&sheets[i])
		n += sheets[i].Rows * sheets[i].Cols
	}
	if n > MaxSheetCells {
		return nil, fmt.Errorf("%w (max %d cells)", ErrTooLarge, MaxSheetCells)
	}
	b := &gridBody{sheets: sheets, named: named}
	b.reproject()
	return newIR(path, mediaType, b), nil
}

func (d *gridBody) text() string              { return d.proj }
func (d *gridBody) lineStarts() []int         { return d.starts }
func (d *gridBody) Sheets() []Sheet           { return d.sheets }
func (d *gridBody) NamedRanges() []NamedRange { return d.named }

func (d *gridBody) reproject() {
	d.proj = projectTabularTSV(d.sheets)
	d.starts = lineStartsOf(d.proj)
}

func projectTabularTSV(sheets []Sheet) string {
	var b strings.Builder
	need := 16
	for _, sh := range sheets {
		need += len(sh.Title) + 16 + sh.Rows*(sh.Cols+1)*8
	}
	b.Grow(need)
	for i, sh := range sheets {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString("# Sheet: ")
		b.WriteString(sh.Title)
		for _, row := range sh.Cells {
			b.WriteByte('\n')
			writeToolRow(&b, row)
		}
	}
	return b.String()
}

// Blocks implements Structured: one kind=sheet block per sheet.
func (d *gridBody) blocks(string) []Block {
	used := make(map[string]int, len(d.sheets))
	out := make([]Block, len(d.sheets))
	line := 1
	for i, sh := range d.sheets {
		next := line + 1 + len(sh.Cells)
		out[i] = Block{
			ID:   sheetBlockID(sh.Title, used),
			Kind: BlockKindSheet,
			Text: sheetPreview(sh),
			Style: StyleMeta{
				Level: i,
				Span:  spanOf(d.proj, d.starts, line, next),
				Attributes: map[string]string{
					"sheet_id": sh.ID,
					"title":    sh.Title,
					"rows":     strconv.Itoa(sh.Rows),
					"cols":     strconv.Itoa(sh.Cols),
				},
			},
		}
		line = next
	}
	return out
}

func sheetBlockID(title string, used map[string]int) string {
	seg := Slugify(title)
	if seg == "" {
		seg = "sheet"
	}
	used[seg]++
	if n := used[seg]; n > 1 {
		return seg + "-" + strconv.Itoa(n)
	}
	return seg
}

func sheetPreview(sh Sheet) string {
	var b strings.Builder
	b.WriteString("rows=")
	b.WriteString(strconv.Itoa(sh.Rows))
	b.WriteString(" cols=")
	b.WriteString(strconv.Itoa(sh.Cols))
	if sh.Rows == 0 || sh.Cols == 0 {
		return b.String()
	}
	b.WriteString(" | ")
	n := 0
	for c := range sh.Cols {
		if c > 0 {
			if n >= headerPreview {
				b.WriteString("…")
				return b.String()
			}
			b.WriteByte('\t')
			n++
		}
		cell := sh.Cells[0][c].Display()
		if n+len(cell) > headerPreview {
			b.WriteString(cell[:headerPreview-n])
			b.WriteString("…")
			return b.String()
		}
		b.WriteString(cell)
		n += len(cell)
	}
	return b.String()
}

// ParseA1 parses A1 or A1:C3 (1-based inclusive).
func ParseA1(s string) (r1, c1, r2, c2 int, err error) {
	return parseA1(s)
}

func parseA1(s string) (r1, c1, r2, c2 int, err error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, 0, 0, 0, fmt.Errorf("%w: empty", ErrInvalidA1)
	}
	left, right, isRange := strings.Cut(s, ":")
	r1, c1, err = parseA1Cell(left)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	if !isRange {
		return r1, c1, r1, c1, nil
	}
	r2, c2, err = parseA1Cell(right)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	if r2 < r1 || c2 < c1 {
		return 0, 0, 0, 0, fmt.Errorf("%w: inverted range %q", ErrInvalidA1, s)
	}
	return r1, c1, r2, c2, nil
}

func parseA1Cell(s string) (row, col int, err error) {
	s = strings.TrimSpace(s)
	i := 0
	for i < len(s) {
		r := s[i]
		if r >= 'a' && r <= 'z' {
			r -= 'a' - 'A'
		}
		if r < 'A' || r > 'Z' {
			break
		}
		col = col*26 + int(r-'A'+1)
		i++
	}
	if i == 0 || i == len(s) {
		return 0, 0, fmt.Errorf("%w %q", ErrInvalidA1, s)
	}
	row, err = strconv.Atoi(s[i:])
	if err != nil || row < 1 || col < 1 {
		return 0, 0, fmt.Errorf("%w %q", ErrInvalidA1, s)
	}
	return row, col, nil
}

// FormatA1 is the 1-based cell address (A1, B2, AA10).
func FormatA1(row, col int) string {
	return colLetters(col) + strconv.Itoa(row)
}

func colLetters(col int) string {
	if col < 1 {
		return ""
	}
	var b [8]byte
	n := len(b)
	for col > 0 {
		col--
		n--
		b[n] = byte('A' + col%26)
		col /= 26
	}
	return string(b[n:])
}

func trimSheet(sh *Sheet) {
	normalizeSheetShape(sh)
	lastR := -1
	lastC := -1
	for r, row := range sh.Cells {
		for c, cell := range row {
			if !cell.empty() {
				if r > lastR {
					lastR = r
				}
				if c > lastC {
					lastC = c
				}
			}
		}
	}
	if lastR < 0 {
		sh.Cells = nil
		sh.Rows, sh.Cols = 0, 0
		return
	}
	sh.Rows = lastR + 1
	sh.Cols = lastC + 1
	sh.Cells = slices.Clip(sh.Cells[:sh.Rows])
	for i := range sh.Cells {
		row := sh.Cells[i]
		if len(row) > sh.Cols {
			row = row[:sh.Cols]
		}
		sh.Cells[i] = slices.Clip(row)
	}
}

func normalizeSheetShape(sh *Sheet) {
	cols := sh.Cols
	for _, row := range sh.Cells {
		if len(row) > cols {
			cols = len(row)
		}
	}
	for i := range sh.Cells {
		extendCells(&sh.Cells[i], cols)
	}
	sh.Rows = len(sh.Cells)
	sh.Cols = cols
}

func extendCells(row *[]Cell, cols int) {
	if n := cols - len(*row); n > 0 {
		*row = slices.Grow(*row, n)
		old := len(*row)
		*row = (*row)[:old+n]
		clear((*row)[old:])
	}
}

func cloneSheet(sh Sheet) Sheet {
	out := sh
	if sh.Cells != nil {
		out.Cells = make([][]Cell, len(sh.Cells))
		for i, row := range sh.Cells {
			out.Cells[i] = slices.Clone(row)
		}
	}
	return out
}

func writeEscapedToolCell(b *strings.Builder, s string) {
	if !strings.ContainsAny(s, "\t\n\r\\") {
		b.WriteString(s)
		return
	}
	for i := range len(s) {
		switch s[i] {
		case '\\':
			b.WriteString(`\\`)
		case '\t':
			b.WriteString(`\t`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		default:
			b.WriteByte(s[i])
		}
	}
}

func writeToolRow(b *strings.Builder, row []Cell) {
	for i, c := range row {
		if i > 0 {
			b.WriteByte('\t')
		}
		writeEscapedToolCell(b, c.Display())
	}
}
