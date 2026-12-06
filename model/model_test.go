package model_test

import (
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/model"
)

// TestNetwork_marksATransportFailureOnce: a marked error is ErrNetwork and
// keeps its text and its cause; nil stays nil.
func TestNetwork_marksATransportFailureOnce(t *testing.T) {
	t.Parallel()
	cause := errors.New("dial refused")

	marked := model.Network(cause)
	again := model.Network(marked)

	if !errors.Is(marked, model.ErrNetwork) || !errors.Is(marked, cause) || marked.Error() != "dial refused" || again.Error() != "dial refused" || model.Network(nil) != nil {
		t.Fatalf("Network(%v) = %v, again %v", cause, marked, again)
	}
}

// TestStops_nameTheirClassAndContextLengthIsMaxTokens: each stop error
// names its telemetry class, and a request over the context window is
// also a token limit.
func TestStops_nameTheirClassAndContextLengthIsMaxTokens(t *testing.T) {
	t.Parallel()
	classes := map[error]string{model.ErrModelRefused: "refused", model.ErrMaxTokens: "max_tokens", model.ErrContextLength: "context_length"}

	for err, want := range classes {
		classed, ok := errors.AsType[interface {
			error
			ErrorClass() string
		}](err)
		if !ok || classed.ErrorClass() != want {
			t.Errorf("%v class = %v, want %s", err, classed, want)
		}
	}
	if model.ErrContextLength.Error() != "max tokens reached: the request is over the context window" || !errors.Is(model.ErrContextLength, model.ErrMaxTokens) || errors.Is(model.ErrMaxTokens, model.ErrContextLength) {
		t.Errorf("%v must be ErrMaxTokens, and not the reverse", model.ErrContextLength)
	}
}
