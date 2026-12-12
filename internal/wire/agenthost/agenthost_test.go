package agenthost

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/wire/frame"
)

func TestReplyAnswersAResultLargerThanTheLinkWithItsError(t *testing.T) {
	var stream bytes.Buffer
	w := NewWriter(&stream)
	req := Envelope{Type: TypeKnowledgeOpen, ID: 3, Job: "digest"}

	sendErr := Reply(func(e Envelope) error { return Write(w, e) }, nil, req, Output{Output: strings.Repeat("x", MaxMessage)}, nil)
	got, readErr := Read(NewReader(&stream))
	var failed Error
	decodeErr := got.Decode(&failed)

	require.NoError(t, sendErr)
	require.NoError(t, readErr)
	require.NoError(t, decodeErr)
	require.Equal(t, Envelope{Type: TypeError, Re: 3, Job: "digest", Body: got.Body}, got)
	require.True(t, strings.HasPrefix(failed.Text, frame.ErrTooLarge.Error()), failed.Text)
}
