package supervisor

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
)

// One stream's frames in order: each side may send a frame only when the
// protocol lets it.
func TestProtocolLetsEachSideSendOnlyWhatItMayNow(t *testing.T) {
	output := wire.Frame[wire.GuestMessage]{Kind: wire.KindStdout, Data: []byte("x")}
	guest := func(typ string) wire.Frame[wire.GuestMessage] {
		return wire.Frame[wire.GuestMessage]{Kind: wire.KindControl, Message: wire.GuestMessage{Type: typ}}
	}
	run := wire.Frame[wire.ClientMessage]{Kind: wire.KindControl, Message: wire.ClientMessage{Type: wire.TypeRun}}
	clientOutput := wire.Frame[wire.ClientMessage]{Kind: wire.KindStdout}
	steps := []struct {
		name     string
		client   *wire.Frame[wire.ClientMessage]
		guest    wire.Frame[wire.GuestMessage]
		accepted bool
	}{
		{"output before ready", nil, output, false},
		{"ready", nil, guest(wire.TypeReady), true},
		{"a second ready", nil, guest(wire.TypeReady), false},
		{"done before a run", nil, guest(wire.TypeDone), false},
		{"client output", &clientOutput, output, false},
		{"a run", &run, output, true},
		{"a run while one goes on", &run, output, false},
		{"the run's output", nil, output, true},
		{"done", nil, guest(wire.TypeDone), true},
		{"output after done", nil, output, false},
	}
	var stream protocol
	for _, step := range steps {
		var accepted bool

		if step.client != nil {
			accepted = stream.fromClient(*step.client)
			stream.running = stream.running || accepted
		} else {
			accepted = stream.fromGuest(step.guest)
		}

		require.Equal(t, step.accepted, accepted, step.name)
	}
}
