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
	case r.rel == "":
		return FileInfo{Name: path.Base(r.point), IsDir: true}, nil
	case r.provider == nil:
		return FileInfo{}, ErrNotExist
	}
	return r.provider.Stat(ctx, r.rel)
}

func (r Route) Open(ctx context.Context) (File, error) {
	switch {
	case r.err != nil:
		return nil, r.err
	case r.rel == "":
		return nil, ErrIsDir
	case r.provider == nil:
		return nil, ErrNotExist
	}
	return r.provider.Open(ctx, r.rel)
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
	case r.provider == nil || r.rel == "":
		return ErrPermission
	case r.readOnly:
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
	return r.provider.Put(ctx, r.rel, data)
}

func (r Route) ReadDir(ctx context.Context) ([]DirEntry, error) {
	switch {
	case r.err != nil:
		return nil, r.err
	case r.provider != nil:
		return r.provider.ReadDir(ctx, r.rel)
	case r.rel != "":
		return nil, ErrNotExist
	case r.point == "/" && len(r.sess.memberEntries()) > 0:
		return []DirEntry{{Name: "workspace", IsDir: true}}, nil
	case r.point == "/":
		return []DirEntry{}, nil
	}
	return r.sess.memberEntries(), nil
}

func (r Route) Remove(ctx context.Context) error {
	if err := r.changeable(); err != nil {
		return err
	}
	return r.provider.Remove(ctx, r.rel)
}

func (r Route) MkdirAll(ctx context.Context) error {
	if err := r.changeable(); err != nil {
		return err
	}
	return r.provider.MkdirAll(ctx, r.rel)
}

// OpenDocument decodes the file with the session's codec for its media
// type: ErrNoCodec when there is none, and the file is not read.
func (r Route) OpenDocument(ctx context.Context) (Document, error) {
	f, err := r.Open(ctx)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return r.decode(ctx, f)
}

// decode decodes f, the open file of the route, with the session's codec
// for its media type.
func (r Route) decode(ctx context.Context, f File) (Document, error) {
	st := f.Stat()
	c, ok := r.sess.codecs.codecs[st.MediaType]
	if !ok {
		return nil, ErrNoCodec
	}
	data, err := readAll(f, st.Size)
	if err != nil {
		return nil, err
	}
	return c.Decode(ctx, r.virtual(), st.MediaType, data)
}

// ReadText decodes the file like OpenDocument, and refuses a document with
// no text form with ErrNotTextual.
func (r Route) ReadText(ctx context.Context) (Textual, error) {
	f, err := r.Open(ctx)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return r.text(ctx, f)
}

// text decodes f, the open file of the route, as text.
func (r Route) text(ctx context.Context, f File) (Textual, error) {
	doc, err := r.decode(ctx, f)
	if err != nil {
		return nil, err
	}
	t, ok := doc.(Textual)
	if !ok {
		return nil, ErrNotTextual
	}
	return t, nil
}
