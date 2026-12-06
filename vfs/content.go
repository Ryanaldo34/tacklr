package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"path"
	"strings"
	"unicode/utf8"
)

// Codec decodes raw bytes into a Document IR.
// mediaType is the file's FileInfo.MediaType; codecs must not re-sniff. A
// codec that is not an IdentityCodec projects its files: the shell
// (vfs.Files) reads one as the Text of its Textual document and refuses
// writes.
type Codec interface {
	MediaTypes() []string
	Decode(ctx context.Context, path, mediaType string, data []byte) (Document, error)
}

// IdentityCodec is a Codec whose persist form is the UTF-8 payload itself
// (no container), so the shell reads and writes its files as bytes.
// TextCodec implements it. Office/cloud codecs (Word, Google Docs) must
// not. Register those codecs under their native media types; do not steal
// text/markdown.
type IdentityCodec interface {
	Codec
	Identity()
}

// codecRegistry maps media types to the codecs a MountSession reads
// documents with. It is immutable: a host adds codecs to its tree with
// OpenVFS.WithCodecs.
type codecRegistry struct {
	codecs map[string]Codec
}

// builtinCodecs is TextCodec for the text types, which every registry has.
// A host adds the rest with OpenVFS.WithCodecs (package vfs/adapters has
// Word and Excel); a mounted backend adds the codecs of its own native
// types (codecSource).
var builtinCodecs = textRegistry(textMediaTypes)

// textRegistry takes the text types as an argument so they are initialized
// first.
func textRegistry(textTypes []string) *codecRegistry {
	r := &codecRegistry{codecs: make(map[string]Codec, len(textTypes))}
	for _, mt := range textTypes {
		r.codecs[mt] = TextCodec{}
	}
	return r
}

// codecSource is a backend with native file types of its own (Drive's
// Google Docs and Sheets). Mounting it adds those codecs to the session.
type codecSource interface {
	codecs() []Codec
}

// adding returns r plus the codecs of types r does not have yet, so two
// mounts of one backend add its codecs once.
func (r *codecRegistry) adding(codecs []Codec) *codecRegistry {
	out := &codecRegistry{codecs: maps.Clone(r.codecs)}
	for _, c := range codecs {
		for _, mt := range c.MediaTypes() {
			if _, ok := out.codecs[mt]; !ok {
				out.codecs[mt] = c
			}
		}
	}
	return out
}

// with returns r plus codecs, leaving r as it is.
func (r *codecRegistry) with(codecs ...Codec) (*codecRegistry, error) {
	out := &codecRegistry{codecs: maps.Clone(r.codecs)}
	for _, c := range codecs {
		if c == nil {
			return nil, errors.New("vfs: codec required")
		}
		types := c.MediaTypes()
		if len(types) == 0 {
			return nil, errors.New("vfs: codec media types required")
		}
		for _, mt := range types {
			if mt == "" {
				return nil, errors.New("vfs: codec media type required")
			}
			if _, exists := out.codecs[mt]; exists {
				return nil, fmt.Errorf("%w: %s", ErrAlreadyRegistered, mt)
			}
			out.codecs[mt] = c
		}
	}
	return out, nil
}

// projected reports whether mediaType has a codec that is not an
// IdentityCodec: its documents read as projected text, not their bytes.
func (r *codecRegistry) projected(mediaType string) bool {
	c, ok := r.codecs[mediaType]
	if !ok {
		return false
	}
	_, identity := c.(IdentityCodec)
	return !identity
}

// octetStream is the media type of a file whose type is not known.
const octetStream = "application/octet-stream"

// mediaTypeOf is the media type of a file: the type its backend declared,
// lowercase without parameters, unless that is empty or octet-stream (the
// backend does not know). Then it is the type of name's extension, else
// the type sniffed from sample's bytes (nil: none to sniff), else
// octet-stream. Every FileInfo.MediaType is this.
func mediaTypeOf(declared, name string, sample func() []byte) string {
	t, _, _ := strings.Cut(declared, ";")
	t = strings.ToLower(strings.TrimSpace(t))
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

// isText reports whether TextCodec owns mediaType.
func isText(mediaType string) bool {
	if strings.HasPrefix(mediaType, "text/") {
		return true
	}
	switch mediaType {
	case "application/json", "application/yaml", "application/toml",
		"application/xml", "application/sql":
		return true
	default:
		return false
	}
}

// textMediaTypes is the unique set of extension-map media types TextCodec
// owns.
var textMediaTypes = uniqueMediaTypes(extMediaTypes)

func uniqueMediaTypes(m map[string]string) []string {
	seen := make(map[string]struct{}, len(m))
	out := make([]string, 0, len(m))
	for _, mt := range m {
		if !isText(mt) {
			continue
		}
		if _, ok := seen[mt]; ok {
			continue
		}
		seen[mt] = struct{}{}
		out = append(out, mt)
	}
	return out
}

func errFileExceeds(limit int) error {
	return fmt.Errorf("%w (max %d bytes)", ErrTooLarge, limit)
}
