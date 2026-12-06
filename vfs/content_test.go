package vfs_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/adapters"
)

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
