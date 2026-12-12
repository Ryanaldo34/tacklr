package frame

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

var format = Format{MaxMessage: 3 * Size, MaxKind: 3}

// frame is one frame of message id with body, followed by rest bytes of
// its message.
func frame(id uint32, kind byte, body []byte, rest int) []byte {
	header := binary.BigEndian.AppendUint32(nil, uint32(len(body))) //nolint:gosec // test sizes
	header = append(header, kind)
	header = binary.BigEndian.AppendUint32(header, id)
	header = binary.BigEndian.AppendUint32(header, uint32(rest)) //nolint:gosec // test sizes
	return append(header, body...)
}

// The frame parser reads bytes from a peer, which is not trusted. Each
// case is one refusal of the parser.
func TestReadRefusesFramesItCannotTrust(t *testing.T) {
	half := make([]byte, Size/2)
	cases := []struct {
		name  string
		input []byte
		err   string
	}{
		{"a frame larger than Size", frame(1, Control, make([]byte, Size+1), 0), "frame: protocol violation: a frame of 65537 bytes is larger than 65536"},
		{"a kind it does not know", frame(1, 4, []byte("{}"), 0), "frame: protocol violation: kind 4 is not known"},
		{"a message larger than the limit", frame(1, 2, half, 3*Size), "frame: protocol violation: a message of 229376 bytes and 0 bytes of unfinished ones pass 196608"},
		{"messages unfinished at once larger than the limit", append(frame(1, 2, half, 2*Size+1), frame(2, 2, half, 0)...), "frame: protocol violation: a message of 32768 bytes and 163841 bytes of unfinished ones pass 196608"},
		{"a frame that does not continue its message", append(frame(1, 2, half, Size), frame(1, 2, half, 0)...), "frame: protocol violation: a frame does not continue message 1"},
		{"a body that ends early", frame(1, Control, []byte("{}"), 0)[:headerSize+1], "frame: body ends early: unexpected EOF"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, _, err := format.NewReader(bytes.NewReader(c.input)).Read()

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

func TestWriteRefusesAMessageLargerThanTheLimit(t *testing.T) {
	var stream bytes.Buffer

	err := format.NewWriter(&stream).Write(2, make([]byte, 2*Size), make([]byte, Size+1))

	require.ErrorIs(t, err, ErrTooLarge)
	require.EqualError(t, err, "frame: the message is larger than the link takes: 196609 bytes, and the link takes 196608")
	require.Zero(t, stream.Len())
}

func TestReadReturnsEachMessageWriteWroteWhole(t *testing.T) {
	var stream bytes.Buffer
	large := bytes.Repeat([]byte("ab"), Size+Size/2)
	w := format.NewWriter(&stream)

	require.NoError(t, w.Write(Control, []byte(`{"code":`), []byte(`3}`)))
	require.NoError(t, w.Write(3, large[:Size-1], large[Size-1:]))
	r := format.NewReader(&stream)
	controlKind, controlBody, controlErr := r.Read()
	dataKind, dataBody, dataErr := r.Read()
	_, _, endErr := r.Read()
	var decoded map[string]int
	decodeErr := Decode(controlBody, &decoded)

	require.NoError(t, errors.Join(controlErr, dataErr, decodeErr))
	require.Equal(t, Control, controlKind)
	require.Equal(t, map[string]int{"code": 3}, decoded)
	require.Equal(t, byte(3), dataKind)
	require.Equal(t, large, dataBody)
	require.ErrorIs(t, endErr, io.EOF)
}

func TestReadReturnsAMessageWhoseFramesCameBetweenAnothersWhole(t *testing.T) {
	first, second := bytes.Repeat([]byte("a"), Size+1), []byte("b")
	stream := bytes.Join([][]byte{frame(1, 2, first[:Size], 1), frame(2, 3, second, 0), frame(1, 2, first[Size:], 0)}, nil)
	r := format.NewReader(bytes.NewReader(stream))

	secondKind, secondBody, secondErr := r.Read()
	firstKind, firstBody, firstErr := r.Read()

	require.NoError(t, errors.Join(secondErr, firstErr))
	require.Equal(t, byte(3), secondKind)
	require.Equal(t, second, secondBody)
	require.Equal(t, byte(2), firstKind)
	require.Equal(t, first, firstBody)
}

func TestConcurrentWritesArriveWholeWithinTheLimit(t *testing.T) {
	stream, sink := io.Pipe()
	w := format.NewWriter(sink)
	messages := [][]byte{bytes.Repeat([]byte("a"), 2*Size), bytes.Repeat([]byte("b"), 2*Size), []byte("c"), bytes.Repeat([]byte("d"), Size+7)}
	var writes sync.WaitGroup
	errs := make([]error, len(messages))
	for i, m := range messages {
		writes.Go(func() { errs[i] = w.Write(2, m) })
	}
	go func() {
		writes.Wait()
		_ = sink.Close()
	}()

	var got [][]byte
	r := format.NewReader(stream)
	for {
		_, body, err := r.Read()
		if err != nil {
			require.ErrorIs(t, err, io.EOF)
			break
		}
		got = append(got, body)
	}

	require.NoError(t, errors.Join(errs...))
	require.ElementsMatch(t, messages, got)
}
