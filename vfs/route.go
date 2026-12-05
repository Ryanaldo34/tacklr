package vfs

import (
	"context"
	"path"
)

// Stat returns the file or directory at the route. The root, /workspace
// and every mount point are directories named by their last segment.
func (r Route) Stat(ctx context.Context) (FileInfo, error) {
	switch {
	case r.err != nil:
		return FileInfo{}, r.err
	case r.Rel == "":
		return FileInfo{Name: path.Base(r.Point), IsDir: true}, nil
	case r.Provider == nil:
		return FileInfo{}, ErrNotExist
	}
	return r.Provider.Stat(ctx, r.Rel)
}

func (r Route) Open(ctx context.Context) (File, error) {
	switch {
	case r.err != nil:
		return nil, r.err
	case r.Rel == "":
		return nil, ErrIsDir
	case r.Provider == nil:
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

// changeable refuses a change of anything but an entry inside a mount
// that takes writes: the root, /workspace and the mount points hold the
// mounts, not files, and are ErrPermission.
func (r Route) changeable() error {
	switch {
	case r.err != nil:
		return r.err
	case r.Provider == nil || r.Rel == "":
		return ErrPermission
	case r.Spec.ReadOnly:
		return ErrReadOnly
	}
	return nil
}

// WriteFile writes data as the whole file, up to MaxReadFileBytes.
func (r Route) WriteFile(ctx context.Context, data []byte) error {
	if err := r.changeable(); err != nil {
		return err
	}
	if len(data) > MaxReadFileBytes {
		return errFileExceeds(MaxReadFileBytes)
	}
	return r.Provider.Put(ctx, r.Rel, data)
}

func (r Route) ReadDir(ctx context.Context) ([]DirEntry, error) {
	switch {
	case r.err != nil:
		return nil, r.err
	case r.Provider != nil:
		return r.Provider.ReadDir(ctx, r.Rel)
	case r.Rel != "":
		return nil, ErrNotExist
	case r.Point == "/" && len(r.sess.memberEntries()) > 0:
		return []DirEntry{{Name: "workspace", IsDir: true}}, nil
	case r.Point == "/":
		return []DirEntry{}, nil
	}
	return r.sess.memberEntries(), nil
}

func (r Route) Remove(ctx context.Context) error {
	if err := r.changeable(); err != nil {
		return err
	}
	return r.Provider.Remove(ctx, r.Rel)
}

func (r Route) MkdirAll(ctx context.Context) error {
	if err := r.changeable(); err != nil {
		return err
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
	return c.Decode(ctx, r.virtual(), st.MediaType, data)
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
