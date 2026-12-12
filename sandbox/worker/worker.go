// Package worker is the init of each sandbox microVM that the supervisor
// (package sandbox/supervisor) boots with Firecracker. The guest is the
// sandbox, and the worker runs inside it: it is not trusted by the host.
//
// The worker's command (cmd/tacklr-sandbox-worker) mounts the guest's file
// systems, then /workspace over 9P2000.L on a vsock connection to the host,
// which the supervisor serves from the session's tree: the guest never
// holds a credential. Then it connects to the host's control port and
// calls Serve, which sends ready and runs each script the supervisor sends
// with bash. When the host closes the connection, it powers the VM off.
package worker

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"sync"
	"syscall"
	"time"

	wire "github.com/ryanaldo34/tacklr/internal/wire/sandbox"
)

// outputDelay is how long a run waits for its output after bash exits. A
// background process that keeps the output open does not hold the run.
const outputDelay = 100 * time.Millisecond

// Runner runs scripts with bash.
type Runner struct {
	// Bash is the path of bash.
	Bash string
	// Dir is the scripts' working directory.
	Dir string
	// Credential is the user and groups the scripts run as. Nil is the
	// worker's own.
	Credential *syscall.Credential
	// Env is the scripts' whole environment.
	Env []string
}

// Run runs script with bash -c and returns its exit code: 128 and the
// signal number when a signal ended it. Each chunk of its stdout and
// stderr goes to output with its frame kind as it comes. The run ends
// when bash exits: what its background processes write later is dropped.
// When ctx ends, the script and every process it started are killed. It
// returns an error if bash cannot start, or the first error of output.
func (r Runner) Run(ctx context.Context, script string, output func(kind byte, data []byte) error) (int, error) {
	cmd := exec.CommandContext(ctx, r.Bash, "-c", script) //nolint:gosec // G204: running the script is the point
	cmd.Dir = r.Dir
	cmd.Env = r.Env
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: r.Credential, Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.Stdout = stream{wire.KindStdout, output}
	cmd.Stderr = stream{wire.KindStderr, output}
	cmd.WaitDelay = outputDelay
	err := cmd.Run()
	exit, exited := errors.AsType[*exec.ExitError](err)
	switch {
	case exited:
		if status, _ := exit.Sys().(syscall.WaitStatus); status.Signaled() {
			return 128 + int(status.Signal()), nil
		}
		return exit.ExitCode(), nil
	case errors.Is(err, exec.ErrWaitDelay):
		return cmd.ProcessState.ExitCode(), nil
	}
	return cmd.ProcessState.ExitCode(), err
}

// stream is one output of a run.
type stream struct {
	kind   byte
	output func(byte, []byte) error
}

func (s stream) Write(p []byte) (int, error) {
	if err := s.output(s.kind, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Serve sends ready, then runs each script the supervisor sends on conn,
// with runner, and replies done, until the supervisor closes the
// connection, which stops the run that goes on. The supervisor sends runs,
// one at a time, and may stop the one that goes on. Each run ends with
// ctx. Serve returns once the run ended, with an error if the connection
// fails or carries a frame it cannot read.
func Serve(ctx context.Context, conn io.ReadWriter, runner Runner) error {
	if err := wire.Write(conn, wire.GuestMessage{Type: wire.TypeReady}); err != nil {
		return err
	}
	var mu sync.Mutex
	output := func(kind byte, data []byte) error {
		mu.Lock()
		defer mu.Unlock()
		return wire.WriteFrame(conn, wire.Frame[wire.GuestMessage]{Kind: kind, Data: data})
	}
	var runs sync.WaitGroup
	defer runs.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.CancelFunc(func() {})
	for {
		f, err := wire.Read[wire.GuestMessage](conn)
		switch {
		case errors.Is(err, io.EOF):
			return nil
		case err != nil:
			return err
		case f.Message.Type == wire.TypeStop:
			stop()
		case f.Message.Type == wire.TypeRun:
			run, cancelRun := context.WithCancel(ctx)
			stop = cancelRun
			runs.Go(func() {
				defer cancelRun()
				code, err := runner.Run(run, f.Message.Script, output)
				done := wire.GuestMessage{Type: wire.TypeDone, Code: code}
				if err != nil {
					done.Error = err.Error()
				}
				mu.Lock()
				defer mu.Unlock()
				_ = wire.Write(conn, done)
			})
		}
	}
}
