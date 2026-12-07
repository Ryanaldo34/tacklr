package adapters

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"strconv"
	"strings"

	"github.com/ryanaldo34/tacklr/vfs"
)

// DOCXMediaType is the media type of a Word document.
const DOCXMediaType = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"

// DOCX is the codec of Word documents: the paragraphs of the main
// document part, in the portable WordprocessingML subset common editors
// write, as a vfs.RichText.
type DOCX struct{}

// MediaTypes implements vfs.Codec.
func (DOCX) MediaTypes() []string { return []string{DOCXMediaType} }

// Decode implements vfs.Codec.
func (DOCX) Decode(_ context.Context, data []byte) (string, error) {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return "", fmt.Errorf("docx: %w", err)
	}
	var w vfs.RichText
	var p *vfs.Paragraph
	var run *vfs.Run
	inText := false
	err = walkPart(zr, "word/document.xml", func(tok xml.Token) {
		switch t := tok.(type) {
		case xml.StartElement:
			switch name := t.Name.Local; {
			case name == "p":
				p = &vfs.Paragraph{}
			case p == nil:
			case name == "pStyle":
				if level, ok := strings.CutPrefix(attr(t, "val"), "Heading"); ok {
					p.Heading, _ = strconv.Atoi(level)
				}
			case name == "numPr":
				p.List = 1
			case name == "r":
				run = &vfs.Run{}
			case run == nil:
			case name == "b":
				run.Bold = true
			case name == "i":
				run.Italic = true
			case name == "strike":
				run.Strike = true
			case name == "tab":
				run.Text += "\t"
			case name == "br" || name == "cr":
				run.Text += "\n"
			case name == "t":
				inText = true
			}
		case xml.CharData:
			if inText {
				run.Text += string(t)
			}
		case xml.EndElement:
			switch t.Name.Local {
			case "t":
				inText = false
			case "r":
				if run != nil && run.Text != "" {
					p.Runs = append(p.Runs, *run)
				}
				run = nil
			case "p":
				if p != nil && len(p.Runs) > 0 {
					w.Paragraph(*p)
				}
				p = nil
			}
		}
	})
	if err != nil {
		return "", fmt.Errorf("docx: %w", err)
	}
	return w.String(), nil
}
