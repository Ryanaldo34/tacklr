package worker_test

import (
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	wire "github.com/ryanaldo34/tacklr/engine/internal/wire/sandbox"
	"github.com/ryanaldo34/tacklr/engine/sandbox/worker"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
)

func runner(t *testing.T) worker.Runner {
	t.Helper()
	return worker.Runner{Bash: "/bin/bash", Dir: t.TempDir(), Env: []string{"PATH=/usr/bin:/bin"}}
}

// supervisor is the supervisor's end of a guest's connection, and its
// messages.
type supervisor struct {
	net.Conn
	send *frame.Writer
	recv *frame.Reader
}

// serve serves r on one end of a connection and returns the other end, as
// the supervisor has it, after ready, and the result of Serve.
func serve(t *testing.T, r worker.Runner) (supervisor, <-chan error) {
	t.Helper()
	conn, end := net.Pipe()
	served := make(chan error, 1)
	go func() { served <- worker.Serve(t.Context(), conn, r) }()
	t.Cleanup(func() { _ = end.Close() })
	s := supervisor{Conn: end, send: wire.NewWriter(end), recv: wire.NewReader(end)}
	ready, err := wire.Read[wire.GuestMessage](s.recv)
	require.NoError(t, err)
	require.Equal(t, wire.TypeReady, ready.Message.Type)
	return s, served
}

// readRun reads messages until a control message, and returns the stdout
// and stderr it got and that message.
func readRun(t *testing.T, conn supervisor) (string, string, wire.GuestMessage) {
	t.Helper()
	var stdout, stderr strings.Builder
	for {
		f, err := wire.Read[wire.GuestMessage](conn.recv)
		require.NoError(t, err)
		switch f.Kind {
		case wire.KindStdout:
			stdout.Write(f.Data)
		case wire.KindStderr:
			stderr.Write(f.Data)
		default:
			return stdout.String(), stderr.String(), f.Message
		}
	}
}

func run(t *testing.T, conn supervisor, script string) {
	t.Helper()
	require.NoError(t, wire.Write(conn.send, wire.GuestMessage{Type: wire.TypeRun, Script: script}))
}

func TestRunStreamsTheOutputAndReturnsTheExitCode(t *testing.T) {
	conn, served := serve(t, runner(t))

	run(t, conn, "printf 'b\\na\\n' | sort; echo warn >&2; head -c 200000 /dev/zero | tr '\\0' x; exit 3")
	stdout, stderr, done := readRun(t, conn)
	run(t, conn, "kill -9 $$")
	_, _, killed := readRun(t, conn)
	require.NoError(t, conn.Close())

	require.Equal(t, "a\nb\n"+strings.Repeat("x", 200000), stdout)
	require.Equal(t, "warn\n", stderr)
	require.Equal(t, 3, done.Code)
	require.Equal(t, 128+int(syscall.SIGKILL), killed.Code)
	require.NoError(t, <-served)
}

func TestRunEndsWhenBashExits(t *testing.T) {
	conn, served := serve(t, runner(t))

	run(t, conn, "sleep 30 & echo $!")
	stdout, _, done := readRun(t, conn)
	require.NoError(t, conn.Close())

	pid, err := strconv.Atoi(strings.TrimSpace(stdout))
	require.NoError(t, err)
	require.NoError(t, syscall.Kill(pid, syscall.SIGKILL))
	require.Equal(t, 0, done.Code)
	require.NoError(t, <-served)
}

func TestStopKillsTheRun(t *testing.T) {
	conn, served := serve(t, runner(t))

	run(t, conn, "echo on; sleep 30")
	f, err := wire.Read[wire.GuestMessage](conn.recv)
	require.NoError(t, err)
	require.NoError(t, wire.Write(conn.send, wire.GuestMessage{Type: wire.TypeStop}))
	_, _, done := readRun(t, conn)
	require.NoError(t, conn.Close())

	require.Equal(t, "on\n", string(f.Data))
	require.Equal(t, 128+int(syscall.SIGKILL), done.Code)
	require.NoError(t, <-served)
}

func TestRunGoesAsTheRunnersUser(t *testing.T) {
	r := runner(t)
	r.Credential = &syscall.Credential{Uid: uint32(os.Getuid()), Gid: uint32(os.Getgid()), NoSetGroups: true} //nolint:gosec // IDs fit in 32 bits
	conn, served := serve(t, r)

	run(t, conn, "id -u")
	stdout, _, done := readRun(t, conn)
	require.NoError(t, conn.Close())

	require.Equal(t, strconv.Itoa(os.Getuid())+"\n", stdout)
	require.Equal(t, 0, done.Code)
	require.NoError(t, <-served)
}

func TestRunReportsABashThatCannotStart(t *testing.T) {
	r := runner(t)
	r.Bash = "/missing/bash"
	conn, served := serve(t, r)

	run(t, conn, "true")
	_, _, done := readRun(t, conn)
	require.NoError(t, conn.Close())

	require.Equal(t, -1, done.Code)
	require.Contains(t, done.Error, "no such file")
	require.NoError(t, <-served)
}

func TestServeStopsTheRunWhenTheSupervisorGoesAway(t *testing.T) {
	conn, served := serve(t, runner(t))

	run(t, conn, "yes")
	_, err := wire.Read[wire.GuestMessage](conn.recv)
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	require.NoError(t, <-served)
}
