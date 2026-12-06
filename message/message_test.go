package message_test

import (
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/message"
)

// TestMessage_MIMETypesListsEachBinaryTypeOnce: a message lists the
// normalized MIME type of each image and file part once, in first-seen
// order, from the file data or else the image's data URL; an image URL that
// is not a data URL is no type. DataURL builds the URL that MIMETypes reads
// back.
func TestMessage_MIMETypesListsEachBinaryTypeOnce(t *testing.T) {
	t.Parallel()
	m := &message.Message{ContentParts: []message.ContentPart{
		{Type: message.ContentTypeInputText, Text: "hi"},
		{Type: message.ContentTypeInputImage, FileData: &message.FileData{MIMEType: " Image/PNG; charset=binary "}},
		{Type: message.ContentTypeInputImage, FileData: &message.FileData{MIMEType: "image/png"}},
		{Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: message.DataURL(" Image/WEBP ", "x")}},
		{Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: "https://example.test/a.gif"}},
		{Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: message.DataURL("", message.DataURL("image/gif", "y"))}},
		{Type: message.ContentTypeInputFile, FileData: &message.FileData{MIMEType: "application/pdf"}},
		{Type: message.ContentTypeInputFile, FileData: &message.FileData{MIMEType: "text/plain"}},
		{Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: message.DataURL("", "z")}},
	}}

	got := m.MIMETypes()

	want := []string{"image/png", "image/webp", "image/gif", "application/pdf", "application/octet-stream"}
	if !slices.Equal(got, want) {
		t.Fatalf("MIMETypes = %q, want %q", got, want)
	}
}

// TestQualifiedName_splitsBackIntoItsNamespaceAndName: a namespaced name
// is namespace__name and splits back; a bare name has no namespace.
func TestQualifiedName_splitsBackIntoItsNamespaceAndName(t *testing.T) {
	t.Parallel()

	ns, name := message.SplitQualified(message.QualifiedName("ado", "greet"))
	bareNS, bare := message.SplitQualified(message.QualifiedName("", "greet"))

	if ns != "ado" || name != "greet" || bareNS != "" || bare != "greet" {
		t.Fatalf("split = %q %q, bare %q %q; want ado greet, then greet alone", ns, name, bareNS, bare)
	}
}
