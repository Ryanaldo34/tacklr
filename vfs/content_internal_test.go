package vfs

import (
	"strings"
	"testing"
)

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

// TestFIFO_dropsTheOldestKeyWhenFull: a full cache drops its oldest key
// for a new one and keeps the others.
func TestFIFO_dropsTheOldestKeyWhenFull(t *testing.T) {
	t.Parallel()
	c := newFIFO[int](2)
	load := func(key string, v int) int {
		got, _ := c.load(key, func() (int, error) { return v, nil })
		return got
	}
	load("a", 1)
	load("b", 2)
	load("c", 3)

	c3, a4 := load("c", 0), load("a", 4)

	if c3 != 3 || a4 != 4 {
		t.Fatalf("c = %d, a = %d, want c kept (3) and a dropped and loaded again (4)", c3, a4)
	}
}
