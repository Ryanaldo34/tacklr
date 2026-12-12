package vfs

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"

	"github.com/ryanaldo34/tacklr/internal/telemetry"
)

// readAhead is the least ReadAt fetches per range request, so sequential
// offset reads (the 9P server) cost one request per window instead of one per call.
const readAhead = 1 << 20

// fetchRange opens n bytes (n > 0) of a remote object from off.
type fetchRange func(ctx context.Context, off, n int64) (io.ReadCloser, error)

// rangeHeader is the HTTP Range value for n bytes from off.
func rangeHeader(off, n int64) string {
	return fmt.Sprintf("bytes=%d-%d", off, off+n-1)
}

// rangeBody returns resp's body, which must be the range asked for.
func rangeBody(resp *http.Response, off, n int64) (io.ReadCloser, error) {
	if resp.StatusCode != http.StatusPartialContent {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("vfs: range %s answered with HTTP %d", rangeHeader(off, n), resp.StatusCode)
	}
	return resp.Body, nil
}

// remoteFile is a read handle on a remote object. ReadAt serves offset
// reads from a read-ahead window filled by range requests, each in a
// tacklr.vfs.read_range span. The 9P server may call ReadAt from several
// goroutines, so mu guards the window.
type remoteFile struct {
	info  FileInfo
	fetch fetchRange

	mu     sync.Mutex
	win    []byte
	winOff int64
}

func (f *remoteFile) Stat() FileInfo { return f.info }

func (f *remoteFile) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("vfs: negative offset %d", off)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for n < len(p) {
		at := off + int64(n)
		if at >= f.info.Size {
			return n, io.EOF
		}
		if at < f.winOff || at >= f.winOff+int64(len(f.win)) {
			if err := f.fill(ctx, at, int64(len(p)-n)); err != nil {
				return n, err
			}
		}
		n += copy(p[n:], f.win[at-f.winOff:])
	}
	return n, nil
}

// fill replaces the window with at least want bytes (and at least
// readAhead) from off, capped at the end of the object.
func (f *remoteFile) fill(ctx context.Context, off, want int64) (err error) {
	ctx, span := telemetry.Tracer().Start(ctx, spanPrefix+"read_range")
	defer func() { endSpan(span, err) }()
	size := min(max(want, readAhead), f.info.Size-off)
	f.win = f.win[:0]
	body, err := f.fetch(ctx, off, size)
	if err != nil {
		return err
	}
	defer body.Close()
	buf := slices.Grow(f.win, int(size))[:size]
	if _, err := io.ReadFull(body, buf); err != nil {
		return err
	}
	f.win, f.winOff = buf, off
	return nil
}

func (*remoteFile) Close() error { return nil }
