package vfs

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// typesCodec is a host codec that claims the media types it lists.
type typesCodec []string

func (c typesCodec) MediaTypes() []string { return c }
func (typesCodec) Decode(context.Context, string, string, []byte) (Document, error) {
	return nil, errors.New("typesCodec decodes nothing")
}

// TestCodecs_textTypesAreBytesAndHostCodecsAreChecked: the text types are
// TextCodec's and not projected, an unregistered type is not projected,
// and a host codec with no codec value, no types, a blank type or a type
// another codec has is refused.
func TestCodecs_textTypesAreBytesAndHostCodecsAreChecked(t *testing.T) {
	t.Parallel()
	for _, mt := range []string{"text/plain", "text/markdown", "text/x-go", "application/json", "application/yaml", "", octetStream} {
		if builtinCodecs.projected(mt) {
			t.Fatalf("projected(%q) = true", mt)
		}
	}
	if c := builtinCodecs.codecs["text/x-go"]; c != (TextCodec{}) {
		t.Fatalf("codec of text/x-go = %v", c)
	}
	for name, codec := range map[string]Codec{
		"nil":       nil,
		"no types":  typesCodec(nil),
		"blank":     typesCodec{""},
		"duplicate": typesCodec{"text/plain"},
	} {
		if _, err := builtinCodecs.with(codec); err == nil {
			t.Fatalf("%s codec registered", name)
		}
	}
}

// TestMediaTypeOf_takesTheDeclaredTypeElseTheNameElseTheBytes: a type a
// backend declares wins without its parameters, and octet-stream or no
// type falls back to the extension, then to at most 512 sniffed bytes:
// UTF-8 text, even with a control byte, is plain text, and sniffed text
// that is not UTF-8 is bytes.
func TestMediaTypeOf_takesTheDeclaredTypeElseTheNameElseTheBytes(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		declared, file string
		sample         []byte
		want           string
	}{
		"a declared type with parameters":         {"Text/Markdown; charset=utf-8", "notes", nil, "text/markdown"},
		"a declared type over the extension":      {"image/png", "blob.txt", nil, "image/png"},
		"a Google type":                           {"application/vnd.google-apps.document", "Spec", nil, "application/vnd.google-apps.document"},
		"octet-stream falls back to the name":     {"application/octet-stream", "main.go", nil, "text/x-go"},
		"S3's binary type falls back too":         {"binary/octet-stream", "a.md", nil, "text/markdown"},
		"no type and no extension is bytes":       {"", "blob", nil, "application/octet-stream"},
		"a long sample sniffs its start":          {"", "README", []byte(strings.Repeat("a", 600) + "\x00"), "text/plain"},
		"text with a control byte is text":        {"", "README", []byte("hello\x01world"), "text/plain"},
		"sniffed HTML that is not UTF-8 is bytes": {"", "page", []byte("<html>\xff"), "application/octet-stream"},
	} {
		var sample func() []byte
		if c.sample != nil {
			sample = func() []byte { return c.sample }
		}

		got := mediaTypeOf(c.declared, c.file, sample)

		if got != c.want {
			t.Errorf("%s: mediaTypeOf(%q, %q) = %q, want %q", name, c.declared, c.file, got, c.want)
		}
	}
}
