// Package frame is the framing every tacklr link shares. A message of a
// kind is cut into frames of at most Size body bytes, each behind a
// 13-byte header: the frame's body length, the kind, the message's id and
// the bytes of the message that follow the frame, each a big-endian
// uint32 but the kind, one byte. The first frame of an id thus declares
// the message's length, and the frame whose rest is zero ends it. Frames
// of the messages a stream's senders write at once interleave, so a large
// message does not hold back the others.
//
// Each link names its own Format: the largest message it takes, which
// bounds what a Reader holds of a stream's unfinished messages at once,
// and the kinds it knows. Kind Control is a JSON body, decoded strictly:
// a field the destination does not have is an error.
package frame

import (
	"encoding/binary"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"sync"
)

// Control is the kind of a message whose body is one JSON value.
const Control byte = 1

// Size is the largest body of one frame: 64 KiB, the initial HTTP/2
// stream window, which keeps the header and the write of each frame under
// 0.1% of what it carries, while the frame of another message waits for
// at most one frame of a large one.
const Size = 64 << 10

const headerSize = 13

// ErrTooLarge is a message larger than the link takes: the Writer refuses
// it without writing.
var ErrTooLarge = errors.New("frame: the message is larger than the link takes")

// ErrViolation is a peer that broke the framing: a frame or a message
// larger than the link takes, a kind it does not know, or a frame that
// does not continue its message.
var ErrViolation = errors.New("frame: protocol violation")

// Format is one link's frames: MaxMessage is the largest message, and the
// most bytes of unfinished messages a stream carries at once; the known
// kinds run from Control to MaxKind.
type Format struct {
	MaxMessage int
	MaxKind    byte
}

// Writer writes messages as frames to one stream. Its Write is safe for
// concurrent use: concurrent messages take turns frame by frame, in the
// order they wait, so a small message waits for at most one frame of each
// message ahead of it; and a message waits to start while the stream's
// unfinished messages and it would pass MaxMessage, as the Reader
// expects.
type Writer struct {
	w      io.Writer
	format Format
	// turn holds the token of the stream's next frame, and buffer is that
	// frame, the token's holder's.
	turn   chan struct{}
	buffer []byte

	mu    sync.Mutex
	space sync.Cond
	open  int
	next  uint32
}

// NewWriter is a Writer of f's messages to w. Each frame is one Write to
// w.
func (f Format) NewWriter(w io.Writer) *Writer {
	writer := &Writer{w: w, format: f, turn: make(chan struct{}, 1)}
	writer.turn <- struct{}{}
	writer.space.L = &writer.mu
	return writer
}

// Write writes the message of kind whose body is parts, in order, as
// frames. It fails with ErrTooLarge, without writing, for a body larger
// than MaxMessage, and with the first error of the stream's Write; the
// stream is then broken.
func (w *Writer) Write(kind byte, parts ...[]byte) error {
	length := 0
	for _, p := range parts {
		length += len(p)
	}
	if length > w.format.MaxMessage {
		return fmt.Errorf("%w: %d bytes, and the link takes %d", ErrTooLarge, length, w.format.MaxMessage)
	}
	w.mu.Lock()
	for w.open+length > w.format.MaxMessage {
		w.space.Wait()
	}
	w.open += length
	w.next++
	id := w.next
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.open -= length
		w.mu.Unlock()
		w.space.Broadcast()
	}()
	part, offset := 0, 0
	for rest := length; ; {
		size := min(rest, Size)
		rest -= size
		<-w.turn
		if cap(w.buffer) < headerSize+size {
			w.buffer = make([]byte, headerSize+size)
		}
		f := w.buffer[:headerSize+size]
		binary.BigEndian.PutUint32(f[0:4], uint32(size)) //nolint:gosec // at most Size
		f[4] = kind
		binary.BigEndian.PutUint32(f[5:9], id)
		binary.BigEndian.PutUint32(f[9:13], uint32(rest)) //nolint:gosec // at most MaxMessage
		for body := f[headerSize:]; len(body) > 0; {
			n := copy(body, parts[part][offset:])
			body, offset = body[n:], offset+n
			if offset == len(parts[part]) {
				part, offset = part+1, 0
			}
		}
		_, err := w.w.Write(f)
		w.turn <- struct{}{}
		if err != nil || rest == 0 {
			return err
		}
	}
}

// Reader reads one stream's messages. It is not safe for concurrent use.
type Reader struct {
	r       io.Reader
	format  Format
	header  [headerSize]byte
	partial map[uint32]partial
	open    int
}

// partial is a message a Reader has some frames of: its kind, its body,
// allocated whole at its first frame, and how much of it came.
type partial struct {
	kind byte
	body []byte
	n    int
}

// NewReader is a Reader of f's messages from r.
func (f Format) NewReader(r io.Reader) *Reader {
	return &Reader{r: r, format: f}
}

// Read reads frames until a message is whole, and returns its kind and
// body. It returns io.EOF when the stream ends before a frame starts, an
// error that ends early for a frame that ends early, and ErrViolation for
// frames it cannot trust.
func (r *Reader) Read() (byte, []byte, error) {
	for {
		if _, err := io.ReadFull(r.r, r.header[:]); err != nil {
			return 0, nil, err
		}
		size := int(binary.BigEndian.Uint32(r.header[0:4]))
		kind := r.header[4]
		id := binary.BigEndian.Uint32(r.header[5:9])
		rest := int(binary.BigEndian.Uint32(r.header[9:13]))
		m, continued := r.partial[id]
		switch {
		case size > Size:
			return 0, nil, fmt.Errorf("%w: a frame of %d bytes is larger than %d", ErrViolation, size, Size)
		case kind < Control || kind > r.format.MaxKind:
			return 0, nil, fmt.Errorf("%w: kind %d is not known", ErrViolation, kind)
		case continued && (kind != m.kind || m.n+size+rest != len(m.body)):
			return 0, nil, fmt.Errorf("%w: a frame does not continue message %d", ErrViolation, id)
		case !continued && r.open+size+rest > r.format.MaxMessage:
			return 0, nil, fmt.Errorf("%w: a message of %d bytes and %d bytes of unfinished ones pass %d", ErrViolation, size+rest, r.open, r.format.MaxMessage)
		case !continued:
			m = partial{kind: kind, body: make([]byte, size+rest)}
			r.open += len(m.body)
		}
		if _, err := io.ReadFull(r.r, m.body[m.n:m.n+size]); err != nil {
			return 0, nil, fmt.Errorf("frame: body ends early: %w", err)
		}
		m.n += size
		if rest == 0 {
			delete(r.partial, id)
			r.open -= len(m.body)
			return m.kind, m.body, nil
		}
		if r.partial == nil {
			r.partial = map[uint32]partial{}
		}
		r.partial[id] = m
	}
}

// Decode decodes the JSON body of a Control message into v, refusing a
// field v does not have.
func Decode(body []byte, v any) error {
	if err := jsonv2.Unmarshal(body, v, json.DefaultOptionsV1(), jsonv2.RejectUnknownMembers(true)); err != nil {
		return fmt.Errorf("frame: body: %w", err)
	}
	return nil
}
