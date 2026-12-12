package sandbox

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// OutputCap is the most bytes of a run's stdout and stderr together that
// its Output keeps.
const OutputCap = 1 << 20

// Output is how a script ran: its exit code, whether its output was cut at
// OutputCap, and its stdout and stderr, with invalid UTF-8 replaced by
// U+FFFD.
type Output struct {
	Exit      int
	Truncated bool
	Stdout    string
	Stderr    string
}

// Warm is a session's worker, kept while the session runs: its first run
// starts it on a supervisor of client for the session and the root of its
// tree, and later runs reuse it. A *RunError or a *credential.Expired
// keeps the worker; any other error of a run closes and drops it, so the
// next run starts a new one. Close ends it.
type Warm struct {
	client        *Client
	session, root string

	mu     sync.Mutex
	worker *Worker
}

// NewWarm is the warm worker of session, whose tree's root is root, on
// client. It starts nothing until its first run.
func NewWarm(client *Client, session, root string) *Warm {
	return &Warm{client: client, session: session, root: root}
}

// Run runs script on the worker with bindings, the turn's mounts, and is
// how it ran. It fails with Start's error or Run's.
func (w *Warm) Run(ctx context.Context, script string, bindings []mount.Binding) (Output, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.worker == nil {
		var err error
		if w.worker, err = w.client.Start(ctx, w.session, w.root); err != nil {
			return Output{}, err
		}
	}
	budget := OutputCap
	stdout, stderr := &capped{left: &budget}, &capped{left: &budget}
	code, err := w.worker.Run(ctx, script, bindings, stdout, stderr)
	if err != nil {
		_, ran := errors.AsType[*RunError](err)
		_, lapsed := errors.AsType[*credential.Expired](err)
		if !ran && !lapsed {
			w.worker.Close()
			w.worker = nil
		}
		return Output{}, err
	}
	return Output{
		Exit: code, Truncated: stdout.truncated || stderr.truncated,
		Stdout: strings.ToValidUTF8(stdout.String(), "�"), Stderr: strings.ToValidUTF8(stderr.String(), "�"),
	}, nil
}

// Close ends the worker, so the supervisor kills it.
func (w *Warm) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.worker != nil {
		w.worker.Close()
	}
	return nil
}

// capped keeps what is written to it while the budget it shares with the
// run's other output lasts, and drops the rest.
type capped struct {
	bytes.Buffer
	left      *int
	truncated bool
}

func (c *capped) Write(p []byte) (int, error) {
	take := min(len(p), *c.left)
	c.truncated = c.truncated || take < len(p)
	*c.left -= take
	_, _ = c.Buffer.Write(p[:take])
	return len(p), nil
}
