package supervisor

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// One stream's frames in order: each side may send a frame only when the
// protocol lets it, what goes on holds only the fields of its type, and a
// run opens the tree again only when its bindings differ from the last.
func TestProtocolLetsEachSideSendOnlyWhatItMayNow(t *testing.T) {
	code := 3
	drive := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Auth: mount.Credential{Token: "t"}}}
	output := wire.Frame{Kind: wire.KindStdout, Data: []byte("x")}
	ctl := func(m wire.Message) wire.Frame { return wire.Frame{Kind: wire.KindControl, Message: m} }
	done := ctl(wire.Message{Type: wire.TypeDone, Code: &code})
	steps := []struct {
		name     string
		guest    bool
		frame    wire.Frame
		forward  wire.Frame
		reopen   bool
		accepted bool
	}{
		{"output before ready", true, output, wire.Frame{}, false, false},
		{"ready", true, ctl(wire.Message{Type: wire.TypeReady, Error: "x"}), ctl(wire.Message{Type: wire.TypeReady}), false, true},
		{"a second ready", true, ctl(wire.Message{Type: wire.TypeReady}), wire.Frame{}, false, false},
		{"output before a run", true, output, wire.Frame{}, false, false},
		{"done before a run", true, done, wire.Frame{}, false, false},
		{"the first run", false, ctl(wire.Message{Type: wire.TypeRun, Script: "ls"}), ctl(wire.Message{Type: wire.TypeRun, Script: "ls"}), true, true},
		{"a run while one goes on", false, ctl(wire.Message{Type: wire.TypeRun, Script: "ls"}), wire.Frame{}, false, false},
		{"the run's output", true, output, output, false, true},
		{"done without a code", true, ctl(wire.Message{Type: wire.TypeDone}), wire.Frame{}, false, false},
		{"done", true, ctl(wire.Message{Type: wire.TypeDone, Code: &code, Script: "x"}), done, false, true},
		{"output after done", true, output, wire.Frame{}, false, false},
		{"a run with the same bindings", false, ctl(wire.Message{Type: wire.TypeRun, Script: "ls"}), ctl(wire.Message{Type: wire.TypeRun, Script: "ls"}), false, true},
		{"its done", true, done, done, false, true},
		{"a run with other bindings", false, ctl(wire.Message{Type: wire.TypeRun, Script: "ls", Bindings: drive}), ctl(wire.Message{Type: wire.TypeRun, Script: "ls"}), true, true},
		{"client output", false, output, wire.Frame{}, false, false},
	}
	var stream protocol
	for _, step := range steps {
		var forward wire.Frame
		var reopen, accepted bool

		if step.guest {
			forward, accepted = stream.fromWorker(step.frame)
		} else if forward, reopen, accepted = stream.fromClient(step.frame); accepted {
			stream.run(step.frame.Message.Bindings)
		}

		require.Equal(t, step.accepted, accepted, step.name)
		require.Equal(t, step.forward, forward, step.name)
		require.Equal(t, step.reopen, reopen, step.name)
	}
}
