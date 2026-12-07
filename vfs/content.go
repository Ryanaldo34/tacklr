package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"path"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/ryanaldo34/tacklr/message"
)

// Codec decodes the files of its media types to the text the shell
// reads. A file whose media type has a codec is a document: it reads as
// its decoded text and cannot be written. Every other file is bytes.
type Codec interface {
	MediaTypes() []string
	Decode(ctx context.Context, data []byte) (string, error)
}

// codecRegistry maps media types to the codecs a MountSession reads
// documents with. It is immutable: a host adds codecs to its tree with
// OpenVFS.WithCodecs, and a mounted backend the codecs of its own native
// types (codecSource).
type codecRegistry map[string]Codec

// codecSource is a backend with native file types of its own (Drive's
// Google Docs and Sheets). Mounting it adds those codecs to the session.
type codecSource interface {
	codecs() []Codec
}

// adding returns r plus the codecs of types r does not have yet, so two
// mounts of one backend add its codecs once.
func (r codecRegistry) adding(codecs []Codec) codecRegistry {
	out := maps.Clone(r)
	for _, c := range codecs {
		for _, mt := range c.MediaTypes() {
			if _, ok := out[mt]; !ok {
				out[mt] = c
			}
		}
	}
	return out
}

// with returns r plus codecs, leaving r as it is. A type that has a codec
// already is ErrAlreadyRegistered.
func (r codecRegistry) with(codecs ...Codec) (codecRegistry, error) {
	out := maps.Clone(r)
	for _, c := range codecs {
		if c == nil || len(c.MediaTypes()) == 0 || slices.Contains(c.MediaTypes(), "") {
			return nil, errors.New("vfs: a codec needs media types")
		}
		for _, mt := range c.MediaTypes() {
			if _, exists := out[mt]; exists {
				return nil, fmt.Errorf("%w: %q", ErrAlreadyRegistered, mt)
			}
			out[mt] = c
		}
	}
	return out, nil
}

// octetStream is the media type of a file whose type is not known.
const octetStream = "application/octet-stream"

// mediaTypeOf is the media type of a file: the type its backend declared,
// lowercase without parameters, unless that is empty or octet-stream (the
// backend does not know). Then it is the type of name's extension, else
// the type sniffed from sample's bytes (nil: none to sniff), else
// octet-stream. Every FileInfo.MediaType is this.
func mediaTypeOf(declared, name string, sample func() []byte) string {
	t := message.NormalizeMIME(declared)
	if t != "" && t != octetStream && t != "binary/octet-stream" {
		return t
	}
	if mt, ok := extMediaTypes[strings.ToLower(path.Ext(name))]; ok {
		return mt
	}
	if sample == nil {
		return octetStream
	}
	if b := sample(); len(b) > 0 {
		return sniffBytes(b)
	}
	return octetStream
}

var extMediaTypes = map[string]string{
	".txt": "text/plain", ".md": "text/markdown", ".markdown": "text/markdown",
	".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
	".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
	".go":   "text/x-go", ".py": "text/x-python",
	".js": "text/javascript", ".mjs": "text/javascript", ".cjs": "text/javascript", ".jsx": "text/javascript",
	".ts": "text/x.typescript", ".tsx": "text/x.typescript",
	".json": "application/json", ".yaml": "application/yaml", ".yml": "application/yaml", ".toml": "application/toml",
	".rs": "text/x-rust", ".java": "text/x-java-source",
	".c": "text/x-c", ".h": "text/x-c", ".cpp": "text/x-c", ".cc": "text/x-c", ".cs": "text/x-csharp",
	".rb": "text/x-ruby", ".php": "text/x-php",
	".sh": "text/x-shellscript", ".bash": "text/x-shellscript",
	".css": "text/css", ".html": "text/html", ".htm": "text/html",
	".xml": "application/xml", ".sql": "application/sql", ".csv": "text/csv",
}

// sniffBytes is the type of sample's first 512 bytes: what
// http.DetectContentType finds when it is not text that is not UTF-8, and
// text/plain for UTF-8 with no NUL that it does not know.
func sniffBytes(sample []byte) string {
	sample = sample[:min(len(sample), 512)]
	mt := mediaTypeOf(http.DetectContentType(sample), "", nil)
	switch {
	case mt == octetStream && utf8.Valid(sample) && bytes.IndexByte(sample, 0) < 0:
		return "text/plain"
	case strings.HasPrefix(mt, "text/") && !utf8.Valid(sample):
		return octetStream
	}
	return mt
}

func errFileExceeds(limit int) error {
	return fmt.Errorf("%w (max %d bytes)", ErrTooLarge, limit)
}
