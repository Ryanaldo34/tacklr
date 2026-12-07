// Package frame is the length-prefixed framing every tacklr link shares: a
// 5-byte header, the body length as a big-endian uint32 and then one kind
// byte, followed by the body. Kind Control is a JSON body, decoded strictly:
// a field the destination does not have is an error. Each link names its
// own Format: the largest body it takes and the kinds it knows.
package frame

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
)

// Control is the kind of a frame whose body is one JSON value.
const Control byte = 1

const headerSize = 5

// Format is one link's frames: MaxBody is the largest body, and the known
// kinds run from Control to MaxKind.
type Format struct {
	MaxBody int
	MaxKind byte
}

// Write writes body as one frame of kind, in one write. It refuses a body
// larger than MaxBody without writing.
func (f Format) Write(w io.Writer, kind byte, body []byte) error {
	length := len(body)
	if length > f.MaxBody {
		return fmt.Errorf("frame: body of %d bytes is larger than %d", length, f.MaxBody)
	}
	var header [headerSize]byte
	binary.BigEndian.PutUint32(header[:4], uint32(length)) //nolint:gosec // at most MaxBody
	header[4] = kind
	_, err := w.Write(append(header[:], body...))
	return err
}

// WriteJSON writes v as one Control frame. v must encode as JSON.
func (f Format) WriteJSON(w io.Writer, v any) error {
	body, _ := json.Marshal(v)
	return f.Write(w, Control, body)
}

// Read reads one frame and returns its kind and body. It returns io.EOF
// when r ends before a frame starts, and refuses a body larger than
// MaxBody, a kind it does not know and a body that ends early.
func (f Format) Read(r io.Reader) (byte, []byte, error) {
	var header [headerSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, nil, err
	}
	length, kind := binary.BigEndian.Uint32(header[:4]), header[4]
	if int64(length) > int64(f.MaxBody) {
		return 0, nil, fmt.Errorf("frame: body of %d bytes is larger than %d", length, f.MaxBody)
	}
	if kind < Control || kind > f.MaxKind {
		return 0, nil, fmt.Errorf("frame: kind %d is not known", kind)
	}
	body := make([]byte, length)
	if _, err := io.ReadFull(r, body); err != nil {
		return 0, nil, fmt.Errorf("frame: body ends early: %w", err)
	}
	return kind, body, nil
}

// Decode decodes the JSON body of a Control frame into v, refusing a field
// v does not have.
func Decode(body []byte, v any) error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(v); err != nil {
		return fmt.Errorf("frame: body: %w", err)
	}
	return nil
}
