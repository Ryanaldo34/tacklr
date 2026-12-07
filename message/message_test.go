package message_test

import (
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/message"
)

// TestMessage_MIMETypesListsEachBinaryTypeOnce: a message lists the
// normalized MIME type of each file and data-URL image once, in first-seen
// order; an https image and a text file are no type.
func TestMessage_MIMETypesListsEachBinaryTypeOnce(t *testing.T) {
	t.Parallel()
	m := &message.Message{ContentParts: []message.ContentPart{
		{Type: message.ContentTypeInputText, Text: "hi"},
		{Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: "data:Image/PNG;base64,x"}},
		{Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: "https://example.test/a.gif"}},
		{Type: message.ContentTypeInputFile, FileData: &message.FileData{Data: "x", MIMEType: " Application/PDF; v=1 "}},
		{Type: message.ContentTypeInputFile, FileData: &message.FileData{Data: "x", MIMEType: "text/plain"}},
		{Type: message.ContentTypeInputFile, FileData: &message.FileData{FileID: "file_1"}},
		{Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: "data:image/png;base64,y"}},
	}}

	got, err := m.MIMETypes()

	if want := []string{"image/png", "application/pdf"}; err != nil || !slices.Equal(got, want) {
		t.Fatalf("MIMETypes = %q %v, want %q", got, err, want)
	}
}

// TestMessage_MIMETypesRefusesAPartAModelCannotRead: an image without a
// URL or with a data URL that is not base64, and a file without its data
// and type or an id, are not content.
func TestMessage_MIMETypesRefusesAPartAModelCannotRead(t *testing.T) {
	t.Parallel()
	for name, p := range map[string]message.ContentPart{
		"an image without a URL":          {Type: message.ContentTypeInputImage},
		"an image of a plain data URL":    {Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: "data:image/png,raw"}},
		"a file with data but no type":    {Type: message.ContentTypeInputFile, FileData: &message.FileData{Data: "x"}},
		"a file with neither data nor id": {Type: message.ContentTypeInputFile},
	} {
		if _, err := (&message.Message{ContentParts: []message.ContentPart{p}}).MIMETypes(); err == nil {
			t.Errorf("%s: no error", name)
		}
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
