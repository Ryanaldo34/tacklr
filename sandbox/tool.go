package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
)

const outputCap = 1 << 20

type runCommandArgs struct {
	Command string `json:"command" desc:"Bash script. Runs as bash -c with cwd /workspace. Use relative paths (work/foo)."`
}

// RunCommand is the run_command tool: the model's bash script runs in the
// session's sandboxed worker, which client starts on a sandbox host on the
// session's first call and keeps warm until the session's harness closes.
// Each run sends the call's bindings, and the supervisor serves the
// worker's /workspace from the session's tree opened with them, with
// tokens from its own Credentials for the root of the session's tree,
// which it refreshes in place during a run. A call whose worker ends
// fails, and the next call starts a new worker; a call whose script hit a
// folder whose credentials lapsed ends with a *mount.Expired naming them,
// and its session waits until the host renews them. Each run is one side
// effect (tacklr.SideEffect) that never runs again on its own, since its
// script may have written to the workspace: a call that runs again after
// a crash gets the logged output back. The turn's
// context bounds each call. It asks no permission itself: a
// host that wants one attaches it, as in
// RunCommand(client).With(tacklr.AskPermission).
func RunCommand(client *Client) *tacklr.Tool {
	key := "sandbox " + client.url.Host
	return tacklr.NewTool(tacklr.ToolConfig{
		Name:        "run_command",
		DisplayName: "Run {command}",
		Description: `Run a bash script in a sandbox, with cwd at this session's workspace root (/workspace). Call for directory listings, grep, sed, find, sort and other shell work on the workspace files.

The sandbox has bash, coreutils, grep, sed and findutils, and no network. Documents (Word, Google Docs) read as their text and cannot be written. Only the workspace files are sure to last between calls.

Returns stdout/stderr. A non-zero exit is still a successful tool result (exit=N in the output). Fails if no command is given.`,
		Category: message.ToolCategoryExecute,
		Access:   tacklr.ToolExecuteAccess,
		Handler: func(args runCommandArgs, cc *tacklr.CallContext) (string, error) {
			command := strings.TrimSpace(args.Command)
			if command == "" {
				return "", tacklr.Correctionf(tacklr.ErrInvalid, "run_command: command is required. Pass a bash script, for example ls work")
			}
			cc.EmitUpdate("Running " + command)
			return tacklr.SideEffect(cc, "run", tacklr.Retry{RetryOn: []tacklr.ErrorKind{}}, func(ctx context.Context, _ tacklr.Attempt) (string, error) {
				warm, _ := tacklr.Resource(cc, key, func() (*warmWorker, error) { return &warmWorker{}, nil })
				warm.mu.Lock()
				defer warm.mu.Unlock()
				if warm.worker == nil {
					var err error
					if warm.worker, err = client.Start(ctx, cc.SessionID(), cc.RootID()); err != nil {
						return "", err
					}
				}
				budget := outputCap
				stdout, stderr := &capped{left: &budget}, &capped{left: &budget}
				code, err := warm.worker.Run(ctx, command, cc.Bindings(), stdout, stderr)
				if err != nil {
					if _, ran := errors.AsType[*RunError](err); !ran {
						warm.worker = nil
					}
					return "", err
				}
				out := stdout.Bytes()
				if len(out) > 0 && out[len(out)-1] != '\n' {
					out = append(out, '\n')
				}
				return fmt.Sprintf("exit=%d truncated=%v\n--- stdout ---\n%s--- stderr ---\n%s", code, stdout.truncated || stderr.truncated, out, stderr.Bytes()), nil
			})
		},
	})
}

// warmWorker is a session's worker, kept for the session's harness life.
// mu guards worker, which a call starts or drops.
type warmWorker struct {
	mu     sync.Mutex
	worker *Worker
}

// Close ends the worker, so the supervisor kills it.
func (w *warmWorker) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.worker != nil {
		w.worker.Close()
	}
	return nil
}

// capped keeps what is written to it while the budget it shares with the
// call's other output lasts, and drops the rest.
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
