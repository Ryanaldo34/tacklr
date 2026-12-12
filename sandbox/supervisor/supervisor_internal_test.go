package supervisor

import (
	"context"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	wire "github.com/ryanaldo34/tacklr/internal/wire/sandbox"
	"github.com/ryanaldo34/tacklr/vfs"
)

func TestARelayWhoseClientHangsUpClosesTheGuestsConnection(t *testing.T) {
	client, hangUp := io.Pipe()
	guest, vm := net.Pipe()
	ended, kill := context.WithCancel(t.Context())
	defer kill()
	l := relay{
		client: client,
		recv:   wire.NewReader(client),
		send:   func(wire.Frame[wire.ClientMessage]) {},
		guest:  guest,
		vm:     &process{ended: ended},
		kill:   kill,
		ws:     newWorkspace(t.Context(), vfs.NewFiles(new(vfs.MountSession))),
		creds:  &broker{asks: make(chan ask)},
	}
	ran := make(chan struct{})
	go func() {
		defer close(ran)
		l.run(t.Context())
	}()

	require.NoError(t, hangUp.Close())
	<-ran
	_, err := vm.Read(make([]byte, 1))

	require.ErrorIs(t, err, io.EOF)
}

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
		} else {
			accepted = stream.fromGuest(step.guest)
		}

		require.Equal(t, step.accepted, accepted, step.name)
	}
}
