package vfs

import (
	"bytes"
	"context"
	"errors"
	"sync"
)

// Files is the POSIX view of a MountSession: the files that a shell sees.
// A document (a file with a codec: Word, a Google Doc) reads as its text
// and refuses writes. Every other file, text or not, reads and writes as
// its bytes. The root lists the mounts, and refuses new entries.
type Files struct {
	ms *MountSession
}

// NewFiles returns the POSIX view of ms.
func NewFiles(ms *MountSession) Files {
	return Files{ms: ms}
}

// OpenMode is how Files.Open opens a file.
type OpenMode struct {
	// Write opens the file for writing. A document refuses it.
	Write bool
	// Create makes the file if it does not exist.
	Create bool
	// Truncate empties the file. It implies Write.
	Truncate bool
}

// document reports whether a file of mediaType is a document.
func (f Files) document(mediaType string) bool {
	_, ok := f.ms.codecs[mediaType]
	return ok
}

// Stat returns the file or directory at p. The size of a document is the
// size of its text, which is decoded once for each Version of the file;
// any other file's is the backend's.
func (f Files) Stat(ctx context.Context, p string) (FileInfo, error) {
	rt := f.ms.Route(ctx, p)
	st, err := rt.Stat(ctx)
	if err != nil || st.IsDir || !f.document(st.MediaType) {
		return st, err
	}
	f.ms.mu.Lock()
	known, ok := f.ms.sizes[rt.virtual()]
	f.ms.mu.Unlock()
	if ok && known.version == st.Version {
		st.Size = known.size
		return st, nil
	}
	text, err := rt.ReadText(ctx)
	if err != nil {
		return FileInfo{}, err
	}
	st.Size = int64(len(text))
	return st, nil
}

// ReadDir lists the directory at p.
func (f Files) ReadDir(ctx context.Context, p string) ([]DirEntry, error) {
	return f.ms.Route(ctx, p).ReadDir(ctx)
}

// Mkdir makes the directory at p and its parents.
func (f Files) Mkdir(ctx context.Context, p string) error {
	return f.ms.Route(ctx, p).MkdirAll(ctx)
}

// Remove removes the file or empty directory at p.
func (f Files) Remove(ctx context.Context, p string) error {
	return f.ms.Route(ctx, p).Remove(ctx)
}

// Rename moves the file at from to to: a copy, then a remove, so it also
// moves a file from one mount to another. Only a file whose mount takes
// changes moves, a document moves nowhere, and nothing moves to a
// document's name.
func (f Files) Rename(ctx context.Context, from, to string) error {
	src := f.ms.Route(ctx, from)
	if err := src.changeable(); err != nil {
		return err
	}
	file, err := src.Open(ctx)
	if err != nil {
		return err
	}
	defer file.Close()
	if f.document(file.Stat().MediaType) || f.document(mediaTypeOf("", to, nil)) {
		return ErrReadOnly
	}
	data, err := readFile(ctx, file)
	if err != nil {
		return err
	}
	if err := f.ms.Route(ctx, to).WriteFile(ctx, data); err != nil {
		return err
	}
	return src.Remove(ctx)
}

// Open opens the file at p. A document opens read-only as its text. Any
// other file opened to read reads from the backend at each offset; opened
// to write, its mount must take changes, and it is read whole (up to
// MaxReadFileBytes) and written back on Sync and Close.
func (f Files) Open(ctx context.Context, p string, mode OpenMode) (*OpenFile, error) {
	mode.Write = mode.Write || mode.Truncate
	rt := f.ms.Route(ctx, p)
	if mode.Write {
		if err := rt.changeable(); err != nil {
			return nil, err
		}
	}
	file, err := rt.Open(ctx)
	switch {
	case errors.Is(err, ErrNotExist) && mode.Create:
		if f.document(mediaTypeOf("", p, nil)) {
			return nil, ErrReadOnly
		}
		if err := rt.WriteFile(ctx, nil); err != nil {
			return nil, err
		}
		return &OpenFile{ms: f.ms, path: p}, nil
	case err != nil:
		return nil, err
	}
	o := &OpenFile{ms: f.ms, path: p, dirty: mode.Truncate, readOnly: !mode.Write}
	st := file.Stat()
	switch {
	case f.document(st.MediaType):
		defer file.Close()
		if mode.Write {
			return nil, ErrReadOnly
		}
		text, err := rt.text(ctx, file)
		if err != nil {
			return nil, err
		}
		o.body = []byte(text)
	case !mode.Write:
		o.bin = file
	case mode.Truncate:
		_ = file.Close()
	default:
		defer file.Close()
		if o.body, err = readFile(ctx, file); err != nil {
			return nil, err
		}
	}
	return o, nil
}

// OpenFile is one open file of Files. Opened to write, it holds the
// file's bytes and writes them back on Sync and Close when they changed.
// Opened to read, it reads the backend's file at each offset, or a
// document's projected text, and refuses writes.
type OpenFile struct {
	mu       sync.Mutex
	ms       *MountSession
	path     string
	body     []byte
	bin      File
	dirty    bool
	readOnly bool
}

// ReadAt reads len(p) bytes at off, and returns io.EOF after the end.
func (o *OpenFile) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.bin != nil {
		return o.bin.ReadAt(ctx, p, off)
	}
	return bytes.NewReader(o.body).ReadAt(p, off)
}

// WriteAt writes p at off. The file may grow up to MaxReadFileBytes.
func (o *OpenFile) WriteAt(p []byte, off int64) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.readOnly {
		return 0, ErrReadOnly
	}
	end := off + int64(len(p))
	if off < 0 || end > MaxReadFileBytes {
		return 0, ErrTooLarge
	}
	if end > int64(len(o.body)) {
		o.body = append(o.body, make([]byte, end-int64(len(o.body)))...)
	}
	copy(o.body[off:], p)
	o.dirty = true
	return len(p), nil
}

// Truncate sets the size of the file to size, up to MaxReadFileBytes.
func (o *OpenFile) Truncate(size int64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	switch {
	case o.readOnly:
		return ErrReadOnly
	case size < 0 || size > MaxReadFileBytes:
		return ErrTooLarge
	case size <= int64(len(o.body)):
		o.body = o.body[:size]
	default:
		o.body = append(o.body, make([]byte, size-int64(len(o.body)))...)
	}
	o.dirty = true
	return nil
}

// Size is the size of the file as this OpenFile sees it.
func (o *OpenFile) Size() int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.bin != nil {
		return o.bin.Stat().Size
	}
	return int64(len(o.body))
}

// Sync writes the file's changes back.
func (o *OpenFile) Sync(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.dirty {
		return nil
	}
	if err := o.ms.Route(ctx, o.path).WriteFile(ctx, o.body); err != nil {
		return err
	}
	o.dirty = false
	return nil
}

// Close writes the file's changes back and releases it.
func (o *OpenFile) Close(ctx context.Context) error {
	err := o.Sync(ctx)
	if o.bin != nil {
		err = errors.Join(err, o.bin.Close())
	}
	return err
}
