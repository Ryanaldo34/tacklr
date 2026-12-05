package supervisor

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// One stream's frames in order: each side may send a frame only when the
// protocol lets it, and what goes on holds only the fields of its type.
func TestProtocolLetsEachSideSendOnlyWhatItMayNow(t *testing.T) {
	code := 3
	output := wire.Frame{Kind: wire.KindStdout, Data: []byte("x")}
	ctl := func(m wire.Message) wire.Frame { return wire.Frame{Kind: wire.KindControl, Message: m} }
	steps := []struct {
		name     string
		guest    bool
		frame    wire.Frame
		forward  wire.Frame
		accepted bool
	}{
		{"output before ready", true, output, wire.Frame{}, false},
		{"ready", true, ctl(wire.Message{Type: wire.TypeReady, Error: "x"}), ctl(wire.Message{Type: wire.TypeReady}), true},
		{"a second ready", true, ctl(wire.Message{Type: wire.TypeReady}), wire.Frame{}, false},
		{"output before a run", true, output, wire.Frame{}, false},
		{"done before a run", true, ctl(wire.Message{Type: wire.TypeDone, ID: 1, Code: &code}), wire.Frame{}, false},
		{"a run without an id", false, ctl(wire.Message{Type: wire.TypeRun, Script: "ls"}), wire.Frame{}, false},
		{"a run", false, ctl(wire.Message{Type: wire.TypeRun, ID: 1, Script: "ls", Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Auth: mount.Credential{Token: "t"}}}}), ctl(wire.Message{Type: wire.TypeRun, ID: 1, Script: "ls"}), true},
		{"the run's output", true, output, output, true},
		{"done without a code", true, ctl(wire.Message{Type: wire.TypeDone, ID: 1}), wire.Frame{}, false},
		{"done", true, ctl(wire.Message{Type: wire.TypeDone, ID: 1, Code: &code, Script: "x"}), ctl(wire.Message{Type: wire.TypeDone, ID: 1, Code: &code}), true},
		{"output after done", true, output, wire.Frame{}, false},
		{"client output", false, output, wire.Frame{}, false},
	}
	var stream protocol
	for _, step := range steps {
		send := stream.fromClient
		if step.guest {
			send = stream.fromWorker
		}

		forward, accepted := send(step.frame)

		require.Equal(t, step.accepted, accepted, step.name)
		require.Equal(t, step.forward, forward, step.name)
	}
}
