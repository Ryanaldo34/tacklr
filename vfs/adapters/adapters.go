// Package adapters has the codecs of Word and Excel files, for
// OpenVFS.WithCodecs.
package adapters

import (
	"archive/zip"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"

	"github.com/ryanaldo34/tacklr/vfs"
)

// Codecs are the Word and Excel codecs.
func Codecs() []vfs.Codec {
	return []vfs.Codec{DOCX{}, XLSX{}}
}

// walkPart calls fn with each XML token of the part name of the package
// zr; a package without the part has none. A part whose header says it
// inflates past vfs.MaxReadFileBytes is vfs.ErrTooLarge, and the zip
// reader fails a part that inflates past its header, so no part inflates
// past the cap.
func walkPart(zr *zip.Reader, name string, fn func(xml.Token)) error {
	f, err := zr.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if st, _ := f.Stat(); st.Size() > vfs.MaxReadFileBytes {
		return fmt.Errorf("%w: %s (max %d bytes)", vfs.ErrTooLarge, name, vfs.MaxReadFileBytes)
	}
	dec := xml.NewDecoder(f)
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		fn(tok)
	}
}

func attr(e xml.StartElement, name string) string {
	for _, a := range e.Attr {
		if a.Name.Local == name {
			return a.Value
		}
	}
	return ""
}
