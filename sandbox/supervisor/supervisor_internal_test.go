package supervisor

import (
	"context"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
	"github.com/ryanaldo34/tacklr/vfs"
)

func TestARelayWhoseClientHangsUpClosesTheGuestsConnection(t *testing.T) {
	client, hangUp := io.Pipe()
	guest, vm := net.Pipe()
	ended, kill := context.WithCancel(t.Context())
	defer kill()
	l := relay{
		client: client,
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
