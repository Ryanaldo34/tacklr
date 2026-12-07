package frame

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

var format = Format{MaxBody: 16, MaxKind: 3}

// The frame parser reads bytes from a peer, which is not trusted. Each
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
		{"a body larger than the limit", frame(17, Control, ""), "frame: body of 17 bytes is larger than 16"},
		{"a kind it does not know", frame(2, 4, "{}"), "frame: kind 4 is not known"},
		{"a body that ends early", frame(10, Control, "{}"), "frame: body ends early: unexpected EOF"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, _, err := format.Read(bytes.NewReader(c.input))

			require.EqualError(t, err, c.err)
		})
	}
}

func TestDecodeRefusesAFieldItDoesNotKnow(t *testing.T) {
	var v struct {
		Type string `json:"type"`
	}

	err := Decode([]byte(`{"type":"ready","extra":1}`), &v)

	require.EqualError(t, err, `frame: body: json: unknown field "extra"`)
}

func TestWriteRefusesABodyLargerThanTheLimit(t *testing.T) {
	var stream bytes.Buffer

	err := format.Write(&stream, 2, make([]byte, 17))

	require.EqualError(t, err, "frame: body of 17 bytes is larger than 16")
	require.Zero(t, stream.Len())
}

func TestReadReturnsTheFramesWriteWrote(t *testing.T) {
	var stream bytes.Buffer

	require.NoError(t, format.WriteJSON(&stream, map[string]int{"code": 3}))
	require.NoError(t, format.Write(&stream, 3, []byte("warn")))
	controlKind, controlBody, controlErr := format.Read(&stream)
	dataKind, dataBody, dataErr := format.Read(&stream)
	_, _, endErr := format.Read(&stream)
	var decoded map[string]int
	decodeErr := Decode(controlBody, &decoded)

	require.NoError(t, errors.Join(controlErr, dataErr, decodeErr))
	require.Equal(t, Control, controlKind)
	require.Equal(t, map[string]int{"code": 3}, decoded)
	require.Equal(t, byte(3), dataKind)
	require.Equal(t, []byte("warn"), dataBody)
	require.ErrorIs(t, endErr, io.EOF)
}
