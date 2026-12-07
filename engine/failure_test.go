package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/session"
)

// TestFailure_namesTheStopAClientActsOn: a turn's failure carries its
// error's text, and the kind of a cancel, a request over the context
// window, the token limit and a refusal; any other failure has no kind.
func TestFailure_namesTheStopAClientActsOn(t *testing.T) {
	t.Parallel()
	for err, want := range map[error]session.Failure{
		fmt.Errorf("step: %w", context.Canceled): {Text: "context canceled", Kind: session.FailCancelled},
		model.ErrContextLength:                   {Text: model.ErrContextLength.Error(), Kind: session.FailContextLength},
		model.ErrMaxTokens:                       {Text: model.ErrMaxTokens.Error(), Kind: session.FailMaxTokens},
		model.ErrModelRefused:                    {Text: model.ErrModelRefused.Error(), Kind: session.FailRefused},
		errors.New("broke"):                      {Text: "broke"},
	} {
		if got := failure(err); *got != want {
			t.Errorf("failure(%v) = %+v; want %+v", err, *got, want)
		}
	}
}

// TestEncode_panicsOnAValueJSONCannotHold: a value the engine cannot log is
// a bug in the engine, not a log entry.
func TestEncode_panicsOnAValueJSONCannotHold(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Fatal("encode of a channel did not panic")
		}
	}()

	encode(make(chan int))
}
