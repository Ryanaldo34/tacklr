package vfs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
)

// fetchFrom serves ranges of data and counts the requests.
func fetchFrom(data []byte, requests *atomic.Int32) fetchRange {
	return func(_ context.Context, off, n int64) (io.ReadCloser, error) {
		requests.Add(1)
		return io.NopCloser(bytes.NewReader(data[off:min(off+n, int64(len(data)))])), nil
	}
}

// Offset reads inside one read-ahead window cost one fetch, reads at other
// offsets run at once, and a read past the end returns EOF.
func TestRemoteFile_offsetReadsShareTheReadAheadWindow(t *testing.T) {
	t.Parallel()
	data := make([]byte, 3<<20+7)
	for i := range data {
		data[i] = byte(i ^ i>>8 ^ i>>16)
	}
	var requests atomic.Int32
	f := &remoteFile{info: FileInfo{Size: int64(len(data))}, fetch: fetchFrom(data, &requests)}

	for off := 0; off < readAhead; off += 4096 {
		buf := make([]byte, 4096)
		if n, err := f.ReadAt(t.Context(), buf, int64(off)); err != nil || !bytes.Equal(buf[:n], data[off:off+n]) {
			t.Fatalf("ReadAt(%d) = %d bytes, err=%v", off, n, err)
		}
	}
	windowRequests := requests.Load()
	var wg sync.WaitGroup
	for _, s := range []struct{ off, n int }{{readAhead - 3, 10}, {100, 3 << 19}, {len(data) / 2, 64}} {
		wg.Go(func() {
			buf := make([]byte, s.n)
			if n, err := f.ReadAt(t.Context(), buf, int64(s.off)); err != nil || !bytes.Equal(buf[:n], data[s.off:s.off+s.n]) {
				t.Errorf("ReadAt(%d, %d) = %d bytes, err=%v", s.off, s.n, n, err)
			}
		})
	}
	wg.Wait()
	tail := make([]byte, 10)
	n, tailErr := f.ReadAt(t.Context(), tail, int64(len(data)-5))
	_, negErr := f.ReadAt(t.Context(), tail, -1)

	if windowRequests != 1 {
		t.Errorf("%d requests for reads inside one window, want 1", windowRequests)
	}
	if !errors.Is(tailErr, io.EOF) || !bytes.Equal(tail[:n], data[len(data)-5:]) {
		t.Errorf("ReadAt past the end = %d bytes, err=%v", n, tailErr)
	}
	if negErr == nil {
		t.Error("ReadAt at a negative offset succeeded")
	}
}

// A body shorter than its size and a fetch that fails both fail the read.
func TestRemoteFile_readsFailWhenTheBodyIsShortOrTheFetchFails(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	short := &remoteFile{info: FileInfo{Size: 10}, fetch: fetchFrom([]byte("abcd"), &requests)}
	down := &remoteFile{info: FileInfo{Size: 10}, fetch: func(context.Context, int64, int64) (io.ReadCloser, error) {
		return nil, credential.ErrExpired
	}}

	_, shortErr := short.ReadAt(t.Context(), make([]byte, 10), 0)
	_, downErr := down.ReadAt(t.Context(), make([]byte, 1), 0)

	if !errors.Is(shortErr, io.ErrUnexpectedEOF) {
		t.Errorf("ReadAt over a short body = %v, want ErrUnexpectedEOF", shortErr)
	}
	if !errors.Is(downErr, credential.ErrExpired) {
		t.Errorf("read after a failed fetch = %v, want the fetch error", downErr)
	}
}
