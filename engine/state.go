package engine

import (
	"encoding/json"
	"fmt"

	"github.com/ryanaldo34/tacklr/session"
)

// checkState fails with session.ErrInvalid for host session state the
// State cannot hold: an empty key, or a value JSON cannot encode.
func checkState(state map[string]any) error {
	for key, value := range state {
		if key == "" {
			return fmt.Errorf("%w: session state key must not be empty", session.ErrInvalid)
		}
		if _, err := json.Marshal(value); err != nil {
			return fmt.Errorf("%w: session state %q: %w", session.ErrInvalid, key, err)
		}
	}
	return nil
}
