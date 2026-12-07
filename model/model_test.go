package model_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/ryanaldo34/tacklr/model"
)

// TestNetwork_marksATransportFailure: a marked error is ErrNetwork and
// keeps its text and its cause.
func TestNetwork_marksATransportFailure(t *testing.T) {
	t.Parallel()
	cause := errors.New("dial refused")

	marked := model.Network(cause)

	if !errors.Is(marked, model.ErrNetwork) || !errors.Is(marked, cause) || marked.Error() != "dial refused" {
		t.Fatalf("Network(%v) = %v", cause, marked)
	}
}

// TestStops_nameTheirClassAndContextLengthIsMaxTokens: each stop error
// names its class, wrapped or not, any other error none, and a request
// over the context window is also a token limit.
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
	if !errors.Is(model.ErrContextLength, model.ErrMaxTokens) {
		t.Errorf("%v must be ErrMaxTokens", model.ErrContextLength)
	}
}
