package engine

import (
	"testing"

	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/session"
)

// TestFailure_namesTheModelsStop: a turn's failure carries its error's
// text and the class of the model's stop a client acts on.
func TestFailure_namesTheModelsStop(t *testing.T) {
	t.Parallel()
	for err, want := range map[error]session.Failure{
		model.ErrContextLength: {Text: model.ErrContextLength.Error(), Kind: session.FailContextLength},
		model.ErrMaxTokens:     {Text: model.ErrMaxTokens.Error(), Kind: session.FailMaxTokens},
		model.ErrModelRefused:  {Text: model.ErrModelRefused.Error(), Kind: session.FailRefused},
	} {
		if got := failure(err); *got != want {
			t.Errorf("failure(%v) = %+v; want %+v", err, *got, want)
		}
	}
}
