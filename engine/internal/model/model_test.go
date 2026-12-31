package model_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/model"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
)

// TestStops_nameTheirClassAndContextLengthIsMaxTokens: each stop error
// names its class, wrapped or not, any other error none, and a request
// over the context window is also a token limit, and a refusal is the
// refused kind's sentinel.
func TestStops_nameTheirClassAndContextLengthIsMaxTokens(t *testing.T) {
	t.Parallel()
	classes := map[error]string{model.ErrModelRefused: "refused", model.ErrMaxTokens: "max_tokens", model.ErrContextLength: "context_length", errors.New("other"): ""}

	for err, want := range classes {
		classed, _ := errors.AsType[interface {
			error
			ErrorClass() string
		}](err)
		if got := model.StopClass(fmt.Errorf("turn: %w", err)); got != want || classed != nil && classed.ErrorClass() != want {
			t.Errorf("%v class = %q, want %q", err, got, want)
		}
	}
	if !errors.Is(model.ErrContextLength, model.ErrMaxTokens) || !errors.Is(model.ErrModelRefused, fault.ErrRefused) {
		t.Errorf("%v must be ErrMaxTokens, and %v fault.ErrRefused", model.ErrContextLength, model.ErrModelRefused)
	}
}

// TestMIMETypes_listsEachBinaryTypeOnce: a message lists the
// normalized MIME type of each file and data-URL image once, in first-seen
// order; an https image and a text file are no type.
func TestMIMETypes_listsEachBinaryTypeOnce(t *testing.T) {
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

	got, err := model.MIMETypes(m)

	if want := []string{"image/png", "application/pdf"}; err != nil || !slices.Equal(got, want) {
		t.Fatalf("MIMETypes = %q %v, want %q", got, err, want)
	}
}

// TestMIMETypes_refusesAPartAModelCannotRead: an image without a
// URL or with a data URL that is not base64, and a file without its data
// and type or an id, are not content.
func TestMIMETypes_refusesAPartAModelCannotRead(t *testing.T) {
	t.Parallel()
	for name, p := range map[string]message.ContentPart{
		"an image without a URL":          {Type: message.ContentTypeInputImage},
		"an image of a plain data URL":    {Type: message.ContentTypeInputImage, ImageURL: &message.ImageURL{URL: "data:image/png,raw"}},
		"a file with data but no type":    {Type: message.ContentTypeInputFile, FileData: &message.FileData{Data: "x"}},
		"a file with neither data nor id": {Type: message.ContentTypeInputFile},
	} {
		if _, err := model.MIMETypes(&message.Message{ContentParts: []message.ContentPart{p}}); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
