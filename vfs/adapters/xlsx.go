package adapters

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/ryanaldo34/tacklr/vfs"
)

// XLSXMediaType is the media type of an Excel workbook.
const XLSXMediaType = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

// XLSX is the codec of Excel workbooks: the sheets of workbook.xml, by
// their relationships, with their cells and shared strings, as
// vfs.WorkbookText.
type XLSX struct{}

// MediaTypes implements vfs.Codec.
func (XLSX) MediaTypes() []string { return []string{XLSXMediaType} }

// Decode implements vfs.Codec.
func (XLSX) Decode(_ context.Context, data []byte) (string, error) {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return "", fmt.Errorf("xlsx: %w", err)
	}
	var sheets []struct{ title, rel string }
	rels := map[string]string{}
	var shared []string
	var text strings.Builder
	inShared := false
	err = errors.Join(
		walkPart(zr, "xl/workbook.xml", func(tok xml.Token) {
			if se, ok := tok.(xml.StartElement); ok && se.Name.Local == "sheet" {
				sheets = append(sheets, struct{ title, rel string }{attr(se, "name"), attr(se, "id")})
			}
		}),
		walkPart(zr, "xl/_rels/workbook.xml.rels", func(tok xml.Token) {
			if se, ok := tok.(xml.StartElement); ok && se.Name.Local == "Relationship" {
				rels[attr(se, "Id")] = attr(se, "Target")
			}
		}),
		walkPart(zr, "xl/sharedStrings.xml", func(tok xml.Token) {
			switch t := tok.(type) {
			case xml.StartElement:
				inShared = t.Name.Local == "t"
			case xml.EndElement:
				inShared = false
				if t.Name.Local == "si" {
					shared = append(shared, text.String())
					text.Reset()
				}
			case xml.CharData:
				if inShared {
					text.Write(t)
				}
			}
		}),
	)
	if err != nil {
		return "", fmt.Errorf("xlsx: %w", err)
	}
	book := make([]vfs.Sheet, 0, len(sheets))
	for _, sh := range sheets {
		target, ok := rels[sh.rel]
		if !ok {
			continue
		}
		target = path.Clean(strings.TrimPrefix(target, "/"))
		if !strings.HasPrefix(target, "xl/") {
			target = path.Join("xl", target)
		}
		cells, err := sheetCells(zr, target, shared)
		if err != nil {
			return "", fmt.Errorf("xlsx: %w", err)
		}
		book = append(book, vfs.Sheet{Title: sh.title, Cells: cells})
	}
	return vfs.WorkbookText(book)
}

// sheetCells is the cells of the sheet part name: a formula, a shared or
// inline string, a boolean or a value, at its single-cell reference.
func sheetCells(zr *zip.Reader, name string, shared []string) ([]vfs.Cell, error) {
	var cells []vfs.Cell
	var cell *vfs.Cell
	var kind, in string
	var inline strings.Builder
	err := walkPart(zr, name, func(tok xml.Token) {
		switch t := tok.(type) {
		case xml.StartElement:
			in = t.Name.Local
			if in == "c" {
				cell, kind = nil, attr(t, "t")
				inline.Reset()
				if row, col, ok := cellRef(attr(t, "r")); ok {
					cell = &vfs.Cell{Row: row, Col: col}
				}
			}
		case xml.CharData:
			switch {
			case cell == nil:
			case in == "f":
				cell.Formula += string(t)
			case in == "v":
				cell.Value += string(t)
			case in == "t" && kind == "inlineStr":
				inline.Write(t)
			}
		case xml.EndElement:
			in = ""
			if t.Name.Local != "c" || cell == nil {
				break
			}
			switch kind {
			case "s":
				i, err := strconv.Atoi(strings.TrimSpace(cell.Value))
				cell.Value = ""
				if err == nil && i >= 0 && i < len(shared) {
					cell.Value = shared[i]
				}
			case "inlineStr":
				cell.Value = inline.String()
			case "b":
				cell.Value = strings.ToUpper(strconv.FormatBool(cell.Value == "1"))
			}
			cells = append(cells, *cell)
			cell = nil
		}
	})
	return cells, err
}

// cellRef is the 0-based row and column of an A1 reference to one cell.
func cellRef(ref string) (row, col int, ok bool) {
	letters := len(ref) - len(strings.TrimLeft(ref, "ABCDEFGHIJKLMNOPQRSTUVWXYZ"))
	n, err := strconv.Atoi(ref[letters:])
	if letters == 0 || err != nil || n < 1 {
		return 0, 0, false
	}
	for _, r := range ref[:letters] {
		col = col*26 + int(r-'A'+1)
	}
	return n - 1, col - 1, true
}
