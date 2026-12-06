package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The frame parser reads bytes from a worker, which is not trusted. Each
// case is one refusal of the parser.
func TestReadRefusesFramesItCannotTrust(t *testing.T) {
	frame := func(length uint32, kind byte, body string) []byte {
		header := binary.BigEndian.AppendUint32(nil, length)
		return append(append(header, kind), body...)
	}
	cases := []struct {
		name  string
		input []byte
		err   string
	}{
		{"a body larger than the limit", frame(MaxBody+1, KindControl, ""), "wire: frame body of 1048577 bytes is larger than 1048576"},
		{"a kind it does not know", frame(2, 9, "{}"), "wire: frame kind 9 is not known"},
		{"a body that ends early", frame(10, KindControl, "{}"), "wire: frame body ends early: unexpected EOF"},
		{"a field it does not know", frame(26, KindControl, `{"type":"ready","extra":1}`), `wire: frame body: json: unknown field "extra"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Read[GuestMessage](bytes.NewReader(c.input))

			require.EqualError(t, err, c.err)
		})
	}
}

func TestWriteRefusesAMessageLargerThanTheLimit(t *testing.T) {
	err := Write(io.Discard, GuestMessage{Type: strings.Repeat("x", MaxBody)})

	require.EqualError(t, err, "wire: frame body of 1048587 bytes is larger than 1048576")
}

func TestReadReturnsTheFramesWriteWrote(t *testing.T) {
	var stream bytes.Buffer
	done := ClientMessage{Type: TypeDone, Code: 3, Expired: []string{"drive"}}

	require.NoError(t, WriteFrame(&stream, Frame[ClientMessage]{Kind: KindControl, Message: done}))
	require.NoError(t, WriteFrame(&stream, Frame[ClientMessage]{Kind: KindStderr, Data: []byte("warn")}))
	control, controlErr := Read[ClientMessage](&stream)
	data, dataErr := Read[ClientMessage](&stream)
	_, endErr := Read[ClientMessage](&stream)

	require.NoError(t, errors.Join(controlErr, dataErr))
	require.Equal(t, Frame[ClientMessage]{Kind: KindControl, Message: done}, control)
	require.Equal(t, Frame[ClientMessage]{Kind: KindStderr, Data: []byte("warn")}, data)
	require.ErrorIs(t, endErr, io.EOF)
}
