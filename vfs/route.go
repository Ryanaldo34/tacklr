package vfs

import (
	"context"
	"io/fs"
)

func (r Route) Stat(ctx context.Context) (FileInfo, error) {
	if r.err != nil {
		return FileInfo{}, r.err
	}
	if r.Provider == nil {
		if r.Rel == "" {
			return FileInfo{Name: ".", Mode: fs.ModeDir | 0o755, IsDir: true}, nil
		}
		return FileInfo{}, ErrNotExist
	}
	return r.Provider.Stat(ctx, r.Rel)
}

func (r Route) Open(ctx context.Context) (File, error) {
	if r.err != nil {
		return nil, r.err
	}
	if r.Rel == "" {
		return nil, ErrIsDir
	}
	if r.Provider == nil {
		return nil, ErrNotExist
	}
	return r.Provider.Open(ctx, r.Rel)
}

// ReadFile reads the whole file, up to MaxReadFileBytes.
func (r Route) ReadFile(ctx context.Context) ([]byte, error) {
	f, err := r.Open(ctx)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return readAll(f, f.Stat().Size)
}

func (r Route) WriteFile(ctx context.Context, data []byte) error {
	if r.err != nil {
		return r.err
	}
	if r.Rel == "" {
		return ErrIsDir
	}
	if r.Provider == nil {
		return ErrNotExist
	}
	if r.Spec.ReadOnly {
		return ErrReadOnly
	}
	if len(data) > MaxReadFileBytes {
		return errFileExceeds(MaxReadFileBytes)
	}
	return r.Provider.Put(ctx, r.Rel, data)
}

func (r Route) ReadDir(ctx context.Context) ([]DirEntry, error) {
	if r.err != nil {
		return nil, r.err
	}
	if r.Provider == nil {
		if r.Rel != "" {
			return nil, ErrNotExist
		}
		if r.Point == "/" {
			if len(r.sess.memberEntries()) > 0 {
				return []DirEntry{{Name: "workspace", IsDir: true, Type: fs.ModeDir}}, nil
			}
			return []DirEntry{}, nil
		}
		return r.sess.memberEntries(), nil
	}
	return r.Provider.ReadDir(ctx, r.Rel)
}

func (r Route) Remove(ctx context.Context) error {
	if r.err != nil {
		return r.err
	}
	if r.Rel == "" {
		return ErrInvalidPath
	}
	if r.Provider == nil {
		return ErrNotExist
	}
	if r.Spec.ReadOnly {
		return ErrReadOnly
	}
	return r.Provider.Remove(ctx, r.Rel)
}

func (r Route) MkdirAll(ctx context.Context) error {
	if r.err != nil {
		return r.err
	}
	if r.Rel == "" {
		return nil
	}
	if r.Provider == nil {
		return ErrNotSupported
	}
	if r.Spec.ReadOnly {
		return ErrReadOnly
	}
	return r.Provider.MkdirAll(ctx, r.Rel)
}

// OpenDocument decodes the file with the session's codec for its media
// type: ErrNoCodec when there is none, and the file is not read.
func (r Route) OpenDocument(ctx context.Context) (Document, error) {
	f, err := r.Open(ctx)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st := f.Stat()
	c, ok := r.sess.codecs.Lookup(st.MediaType)
	if !ok {
		return nil, ErrNoCodec
	}
	data, err := readAll(f, st.Size)
	if err != nil {
		return nil, err
	}
	return c.Decode(ctx, r.virtual(), normalizeMediaType(st.MediaType), data)
}

func (r Route) ReadText(ctx context.Context) (Textual, error) {
	doc, err := r.OpenDocument(ctx)
	if err != nil {
		return nil, err
	}
	t, ok := doc.(Textual)
	if !ok {
		return nil, ErrNotTextual
	}
	return t, nil
}
