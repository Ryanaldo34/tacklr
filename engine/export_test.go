package engine

import (
	"context"
	"time"
)

// NewWithBackoff is New with first retry wait backoff, so a test waits
// milliseconds where a deployment waits seconds.
func NewWithBackoff(ctx context.Context, cfg Config, backoff time.Duration) (*Engine, error) {
	e, err := New(ctx, cfg)
	if err == nil {
		e.reload.Backoff = backoff
	}
	return e, err
}
