package sandbox

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
)

const (
	runCommandTimeout = 60 * time.Second
	outputCap         = 1 << 20
)

type runCommandArgs struct {
	Command string `json:"command" desc:"Bash script. Runs as bash -c with cwd /workspace. Use relative paths (work/foo)."`
}

// RunCommand is the run_command tool: the model's bash script runs in a
// sandboxed worker that client starts on a sandbox host, whose supervisor
// opens the session's tree with the turn's bindings. Each call starts a
// worker and ends it, so nothing but the workspace lasts from one call to
// the next. It asks for execute permission unless the host lists it in
// AgentOptions.AllowTools.
func RunCommand(client *Client) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{
		Name:        "run_command",
		DisplayName: "Run {command}",
		Description: `Run a bash script in a sandbox, with cwd at this session's workspace root (/workspace). Call for directory listings, grep, sed, find, sort and other shell work on the workspace files.

The sandbox has bash, coreutils, grep, sed and findutils, and no network. Documents (Word, Google Docs) read as their text and cannot be written. Nothing but the workspace files lasts between calls.

May pause for execute permission. Returns stdout/stderr. A non-zero exit is still a successful tool result (exit=N in the output). Fails if no command is given.`,
		Category: message.ToolCategoryExecute,
		Access:   tacklr.ToolExecuteAccess,
		Timeout:  runCommandTimeout,
		OnCall:   []tacklr.OnCallFunc{tacklr.ToolPermissionOnCall},
		Handler: func(ctx context.Context, args runCommandArgs, cc *tacklr.CallContext) (string, error) {
			command := strings.TrimSpace(args.Command)
			if command == "" {
				return "", tacklr.Correctionf(tacklr.ErrInvalid, "run_command: command is required. Pass a bash script, for example ls work")
			}
			cc.EmitUpdate("Running " + command)
			worker, err := client.Start(ctx, cc.SessionID(), cc.Bindings())
			if err != nil {
				return "", err
			}
			defer worker.Close()
			budget := outputCap
			stdout, stderr := &capped{left: &budget}, &capped{left: &budget}
			code, err := worker.Run(ctx, command, stdout, stderr)
			if err != nil {
				return "", err
			}
			out := stdout.Bytes()
			if len(out) > 0 && out[len(out)-1] != '\n' {
				out = append(out, '\n')
			}
			return fmt.Sprintf("exit=%d truncated=%v\n--- stdout ---\n%s--- stderr ---\n%s", code, stdout.truncated || stderr.truncated, out, stderr.Bytes()), nil
		},
	})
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
