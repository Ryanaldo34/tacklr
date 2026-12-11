package model_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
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
