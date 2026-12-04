package vfs_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/adapters"
)

// typesCodec is a host codec that claims the media types it lists. The
// registry checks the types when the host registers the codec.
type typesCodec []string

func (c typesCodec) MediaTypes() []string { return c }
func (typesCodec) Decode(context.Context, string, string, []byte) (vfs.Document, error) {
	return nil, errors.New("typesCodec decodes nothing")
}

// The built-in codecs own the text types as identity (the raw bytes are the
// text). An empty or unregistered type is neither identity nor projected,
// and the text codec decodes an empty or octet-stream type as plain text.
// Markdown has structure and plain text has none.
func TestContentRegistry_builtinsOwnTextTypes(t *testing.T) {
	t.Parallel()
	r, err := vfs.NewContentRegistry()
	if err != nil {
		t.Fatal(err)
	}
	for _, mt := range []string{
		"text/plain", "text/markdown", "text/x-go", "application/json",
		"application/yaml", "text/plain; charset=utf-8",
	} {
		if !r.Identity(mt) {
			t.Fatalf("Identity(%q) = false, want plaintext writable", mt)
		}
	}
	for _, mt := range []string{
		"", "application/octet-stream", "image/png", adapters.DOCXMediaType,
		"application/vnd.google-apps.document", "application/vnd.notion.page",
	} {
		if r.Identity(mt) || r.Projected(mt) {
			t.Fatalf("Identity or Projected(%q) = true, want neither", mt)
		}
	}
	if c, ok := r.Lookup("text/x-go; charset=utf-8"); !ok || c != (vfs.TextCodec{}) {
		t.Fatal("no text codec for text/x-go with a charset")
	}
	for _, mt := range []string{"", "application/octet-stream"} {
		doc, err := (vfs.TextCodec{}).Decode(t.Context(), "/x", mt, []byte("hi"))
		if err != nil || doc.MediaType() != "text/plain" {
			t.Fatalf("decode of %q = %+v err=%v, want text/plain", mt, doc, err)
		}
	}
	if !r.HasStructure("text/markdown") || r.HasStructure("text/plain") {
		t.Fatal("HasStructure: want Markdown only")
	}
}

// A host codec with no codec value, no types or a blank type is refused. A
// type has no codec until one registers it, and a decode with a canceled
// context fails.
func TestNewContentRegistry_refusesBadCodecsAndUnknownTypes(t *testing.T) {
	t.Parallel()
	for name, codec := range map[string]vfs.Codec{
		"nil":      nil,
		"no types": typesCodec(nil),
		"blank":    typesCodec{""},
	} {
		if _, err := vfs.NewContentRegistry(codec); err == nil {
			t.Fatalf("%s codec registered", name)
		}
	}
	r, err := vfs.NewContentRegistry()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := r.Lookup("application/x-unknown"); ok {
		t.Fatal("an unregistered type has a codec")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := (vfs.TextCodec{}).Decode(canceled, "/x", "text/plain", []byte("a")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled decode = %v", err)
	}
}

// A BlockCodec reports its types, and fails when its normalizer cannot
// decode the bytes.
func TestBlockCodec_failsWhenItsNormalizerCannotDecode(t *testing.T) {
	t.Parallel()
	docx := vfs.BlockCodec{Types: []string{adapters.DOCXMediaType}, Normalizer: adapters.DOCX{}}

	_, badZipErr := docx.Decode(t.Context(), "/x", adapters.DOCXMediaType, []byte("not a zip"))

	if got := docx.MediaTypes(); len(got) != 1 || got[0] != adapters.DOCXMediaType {
		t.Fatalf("MediaTypes = %v", got)
	}
	if badZipErr == nil {
		t.Fatal("a bad zip decoded")
	}
}
