package engine

import (
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/session"
)

// TestCheckState_refusesStateJSONCannotHold: values JSON holds
// and no state pass; an empty key and a value JSON cannot hold are
// invalid.
func TestCheckState_refusesStateJSONCannotHold(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		state map[string]any
		err   error
	}{
		"values":       {map[string]any{"tier": "pro", "n": 3}, nil},
		"none":         {nil, nil},
		"an empty key": {map[string]any{"": 1}, session.ErrInvalid},
		"a func value": {map[string]any{"f": func() {}}, session.ErrInvalid},
	} {
		// Act
		err := checkState(tc.state)

		// Assert
		if !errors.Is(err, tc.err) || (tc.err == nil) != (err == nil) {
			t.Errorf("%s: checkState = %v; want %v", name, err, tc.err)
		}
	}
}

// TestEncode_panicsOnAValueJSONCannotHold: a value the engine cannot log is
// a bug in the engine, not a log entry.
func TestEncode_panicsOnAValueJSONCannotHold(t *testing.T) {
	t.Parallel()
	// Arrange
	defer func() {
		// Assert
		if recover() == nil {
			t.Fatal("encode of a channel did not panic")
		}
	}()

	// Act
	encode(make(chan int))
}
