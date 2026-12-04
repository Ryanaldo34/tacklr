package vfs

import (
	"bytes"
	"context"
	"errors"
	"path"
	"strings"
	"sync"
	"time"
)

// fifo is a mutexed insertion-order cache (not a promoting LRU).
type fifo[T any] struct {
	mu    sync.Mutex
	cap   int
	keys  []string
	items map[string]T
}

func newFIFO[T any](n int) *fifo[T] {
	return &fifo[T]{cap: n, items: make(map[string]T)}
}

// load is the value for key, from c or else from fetch, which c then
// keeps. A new key evicts the oldest key when c is full; two loads of one
// key at once keep it twice, and it is evicted with its first.
func (c *fifo[T]) load(key string, fetch func() (T, error)) (T, error) {
	c.mu.Lock()
	v, ok := c.items[key]
	c.mu.Unlock()
	if ok {
		return v, nil
	}
	v, err := fetch()
	if err != nil {
		return v, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.keys) >= c.cap {
		delete(c.items, c.keys[0])
		c.keys = c.keys[1:]
	}
	c.keys = append(c.keys, key)
	c.items[key] = v
	return v, nil
}

// native is the bytes of a Google Doc or Sheet for its codec, kept per
// modification time: from the Docs or Sheets API when the mount has the
// client, else the HTML export. Other native files have no codec.
func (p *driveProvider) native(ctx context.Context, meta DriveMeta) ([]byte, error) {
	var api NativeAPI
	switch meta.MimeType {
	case mimeGoogleDocument:
		api = p.docs
	case mimeGoogleSpreadsheet:
		api = p.sheets
	default:
		return nil, ErrNoCodec
	}
	key := meta.ID + "\x00" + meta.ModTime.UTC().Format(time.RFC3339Nano)
	return p.cache.load(key, func() ([]byte, error) {
		if api != nil {
			return api.Get(ctx, meta.ID)
		}
		body, size, err := p.api.Export(ctx, meta.ID, mimeExportHTMLZip)
		if err != nil {
			return nil, err
		}
		defer body.Close()
		return readAll(body, size)
	})
}

// mkdirs makes every missing folder of rel, a path under the root, and
// returns the last.
func (p *driveProvider) mkdirs(ctx context.Context, rel string) (DriveMeta, error) {
	root, err := p.root(ctx)
	if err != nil {
		return DriveMeta{}, err
	}
	return mkdirs(ctx, root, rel,
		func(ctx context.Context, parent DriveMeta, name string) (DriveMeta, bool, error) {
			child, err := p.lookupChild(ctx, parent.ID, name, true)
			return child, child.dir(), err
		},
		func(ctx context.Context, parent DriveMeta, name string) (DriveMeta, error) {
			return p.api.Mkdir(ctx, parent.ID, name)
		})
}

// Put implements Provider. A native Google file takes no bytes. A new
// file's missing folders are made first.
func (p *driveProvider) Put(ctx context.Context, rel string, body []byte) error {
	meta, err := p.resolve(ctx, rel)
	switch {
	case err == nil && isGoogleNativeFile(meta.MimeType):
		return ErrNotSupported
	case err == nil:
		_, err = p.api.PutMedia(ctx, meta.ID, mediaTypeOf(meta.MimeType, meta.Name, nil), bytes.NewReader(body), int64(len(body)))
		return err
	case !errors.Is(err, ErrNotExist):
		return err
	}
	dir, leaf := path.Split(rel)
	parent, err := p.mkdirs(ctx, strings.TrimSuffix(dir, "/"))
	if err != nil {
		return err
	}
	media := DetectMediaType(leaf, nil)
	_, err = p.api.Create(ctx, parent.ID, leaf, media, media, bytes.NewReader(body), int64(len(body)))
	return err
}
