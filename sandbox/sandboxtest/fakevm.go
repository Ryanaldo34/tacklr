package sandboxtest

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/hugelgupf/p9/linux"
	"github.com/hugelgupf/p9/p9"

	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
	"github.com/ryanaldo34/tacklr/sandbox/worker"
)

// fakeVMName is the name of FakeVM's link to the test binary.
const fakeVMName = "firecracker"

// Main is the TestMain of a test binary that uses FakeVM. Started as
// FakeVM, the test binary stands in for Firecracker: it reads the VM's
// configuration file (--config-file), finds the VM's vsock socket, and
// does what steps.txt, next to its own path, says, one step a line:
//
//	connect   connect to the supervisor's control port, as a guest's init
//	cat PATH TEXT  read PATH of /workspace over 9P2000.L, on the one 9P connection of the VM, and fail unless it is TEXT
//	expired PATH   read PATH of /workspace as cat does, and fail unless its credentials expired (EKEYEXPIRED)
//	send JSON write a control frame
//	raw HEX   write raw bytes
//	expect JSON  read one frame, and fail unless it is the control message JSON
//	close     close the control connection
//	serve     serve the supervisor with the worker (package worker): bash in the VM's directory
//	hang      wait until the supervisor kills it
//	exit N    exit with code N
//
// It exits 0 after the last step. Otherwise Main runs the tests.
func Main(m *testing.M) {
	if filepath.Base(os.Args[0]) != fakeVMName {
		os.Exit(m.Run())
	}
	code, err := fakeVM()
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakevm:", err)
	}
	os.Exit(code)
}

// fakeVM does the steps and returns the exit code.
func fakeVM() (int, error) {
	var vsock string
	for i, arg := range os.Args {
		if arg == "--config-file" && i+1 < len(os.Args) {
			raw, err := os.ReadFile(os.Args[i+1]) //nolint:gosec // G703: the supervisor's own configuration file
			if err != nil {
				return 1, err
			}
			var config struct {
				Vsock struct {
					UDSPath string `json:"uds_path"`
				} `json:"vsock"`
			}
			if err := json.Unmarshal(raw, &config); err != nil {
				return 1, err
			}
			vsock = config.Vsock.UDSPath
		}
	}
	steps, err := os.ReadFile(filepath.Join(filepath.Dir(os.Args[0]), "steps.txt")) //nolint:gosec // G703: the test's steps, next to this program
	if err != nil {
		return 1, err
	}
	var conn net.Conn
	var workspace p9.File
	for line := range strings.Lines(string(steps)) {
		verb, arg, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		switch verb {
		case "connect":
			if conn, err = net.Dial("unix", fmt.Sprintf("%s_%d", vsock, wire.ControlPort)); err != nil {
				return 1, err
			}
		case "cat", "expired":
			path, want, _ := strings.Cut(arg, " ")
			if workspace == nil {
				if workspace, err = attach(fmt.Sprintf("%s_%d", vsock, wire.WorkspacePort)); err != nil {
					return 1, err
				}
			}
			got, err := cat(workspace, path)
			switch {
			case verb == "expired" && !errors.Is(err, linux.EKEYEXPIRED):
				return 1, fmt.Errorf("%s: %w, want EKEYEXPIRED", path, err)
			case verb == "cat" && err != nil:
				return 1, err
			case verb == "cat" && got != want:
				return 1, fmt.Errorf("%s is %q, want %q", path, got, want)
			}
		case "send":
			var m wire.Message
			if err := json.Unmarshal([]byte(arg), &m); err != nil {
				return 1, err
			}
			if err := wire.Write(conn, m); err != nil {
				return 1, err
			}
		case "raw":
			b, err := hex.DecodeString(arg)
			if err != nil {
				return 1, err
			}
			if _, err := conn.Write(b); err != nil {
				return 1, err
			}
		case "expect":
			var want wire.Message
			if err := json.Unmarshal([]byte(arg), &want); err != nil {
				return 1, err
			}
			got, err := wire.Read(conn)
			if err != nil {
				return 1, err
			}
			if !reflect.DeepEqual(got.Message, want) {
				return 1, fmt.Errorf("read %+v, want %+v", got.Message, want)
			}
		case "close":
			if err := conn.Close(); err != nil {
				return 1, err
			}
		case "serve":
			if err := worker.Serve(conn, worker.Runner{Bash: "/bin/bash", Dir: filepath.Dir(vsock), Env: []string{"PATH=/usr/bin:/bin"}}); err != nil {
				return 1, err
			}
		case "hang":
			select {}
		case "exit":
			code, err := strconv.Atoi(arg)
			return code, err
		default:
			return 1, fmt.Errorf("unknown step %q", verb)
		}
	}
	return 0, nil
}

// attach connects to the 9P2000.L server at socket, as the guest's mount
// of /workspace does, and returns its root.
func attach(socket string) (p9.File, error) {
	conn, err := net.Dial("unix", socket)
	if err != nil {
		return nil, err
	}
	client, err := p9.NewClient(conn)
	if err != nil {
		return nil, err
	}
	return client.Attach("")
}

// cat reads path of root.
func cat(root p9.File, path string) (string, error) {
	_, file, err := root.Walk(strings.Split(path, "/"))
	if err != nil {
		return "", err
	}
	defer file.Close()
	if _, _, err := file.Open(p9.ReadOnly); err != nil {
		return "", err
	}
	var b strings.Builder
	_, err = io.Copy(&b, io.NewSectionReader(file, 0, 1<<20))
	return b.String(), err
}
