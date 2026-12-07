package vfs

import (
	"context"
	"path"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/telemetry"
)

// The span of each provider call (tacklr.vfs.<op>), the mount it is on,
// and the event of a call that failed, with its path and error.
const (
	spanPrefix    = "tacklr.vfs."
	attrMount     = "tacklr.vfs.mount"
	eventFailed   = "vfs.failed"
	eventAttrPath = "vfs.path"
)

// traced runs fn, the provider call op of the route, in its span in the
// trace of ctx.
func (r Route) traced(ctx context.Context, op string, fn func(ctx context.Context) error) error {
	ctx, span := telemetry.Tracer().Start(ctx, spanPrefix+op, trace.WithAttributes(attribute.String(attrMount, r.point)))
	err := fn(ctx)
	if err != nil {
		telemetry.EmitEvent(ctx, eventFailed, attribute.String(eventAttrPath, r.virtual()), attribute.String(telemetry.EventAttrError, err.Error()))
	}
	endSpan(span, err)
	return err
}

// endSpan ends span, failed with error.type other when err is not nil.
func endSpan(span trace.Span, err error) {
	if err != nil {
		span.SetAttributes(attribute.String(telemetry.AttrErrorType, telemetry.ErrorClassOther))
		span.SetStatus(codes.Error, telemetry.ErrorClassOther)
	}
	span.End()
}

// Stat returns the file or directory at the route. The root, /workspace
// and every mount point are directories named by their last segment.
func (r Route) Stat(ctx context.Context) (st FileInfo, err error) {
	switch {
	case r.err != nil:
		return FileInfo{}, r.err
	case r.rel == "":
		return FileInfo{Name: path.Base(r.point), IsDir: true}, nil
	case r.provider == nil:
		return FileInfo{}, ErrNotExist
	}
	err = r.traced(ctx, "stat", func(ctx context.Context) (err error) {
		st, err = r.provider.Stat(ctx, r.rel)
		return err
	})
	return st, err
}

// Open opens the file at the route to read.
func (r Route) Open(ctx context.Context) (f File, err error) {
	switch {
	case r.err != nil:
		return nil, r.err
	case r.rel == "":
		return nil, ErrIsDir
	case r.provider == nil:
		return nil, ErrNotExist
	}
	err = r.traced(ctx, "open", func(ctx context.Context) (err error) {
		f, err = r.provider.Open(ctx, r.rel)
		return err
	})
	return f, err
}

// ReadFile reads the whole file, up to MaxReadFileBytes.
func (r Route) ReadFile(ctx context.Context) ([]byte, error) {
	f, err := r.Open(ctx)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return readFile(ctx, f)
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
	return r.traced(ctx, "put", func(ctx context.Context) error { return r.provider.Put(ctx, r.rel, data) })
}

// ReadDir lists the directory at the route.
func (r Route) ReadDir(ctx context.Context) (ents []DirEntry, err error) {
	switch {
	case r.err != nil:
		return nil, r.err
	case r.provider != nil:
		err = r.traced(ctx, "read_dir", func(ctx context.Context) (err error) {
			ents, err = r.provider.ReadDir(ctx, r.rel)
			return err
		})
		return ents, err
	case r.rel != "":
		return nil, ErrNotExist
	case r.point == "/" && len(r.sess.memberEntries()) > 0:
		return []DirEntry{{Name: "workspace", IsDir: true}}, nil
	case r.point == "/":
		return []DirEntry{}, nil
	}
	return r.sess.memberEntries(), nil
}

// Remove removes the file or empty directory at the route.
func (r Route) Remove(ctx context.Context) error {
	if err := r.changeable(); err != nil {
		return err
	}
	return r.traced(ctx, "remove", func(ctx context.Context) error { return r.provider.Remove(ctx, r.rel) })
}

// MkdirAll makes the directory at the route and its parents.
func (r Route) MkdirAll(ctx context.Context) error {
	if err := r.changeable(); err != nil {
		return err
	}
	return r.traced(ctx, "mkdir", func(ctx context.Context) error { return r.provider.MkdirAll(ctx, r.rel) })
}

// ReadText is the document at the route as its text, decoded by the
// session's codec for its media type: ErrNoCodec when there is none, and
// then the file is not read.
func (r Route) ReadText(ctx context.Context) (string, error) {
	f, err := r.Open(ctx)
	if err != nil {
		return "", err
	}
	defer f.Close()
	return r.text(ctx, f)
}

// text decodes f, the open file of the route, with the session's codec
// for its media type, and keeps the size of its text for Files.Stat.
func (r Route) text(ctx context.Context, f File) (string, error) {
	st := f.Stat()
	c, ok := r.sess.codecs[st.MediaType]
	if !ok {
		return "", ErrNoCodec
	}
	data, err := readFile(ctx, f)
	if err != nil {
		return "", err
	}
	text, err := c.Decode(ctx, data)
	if err == nil && st.Version != "" {
		r.sess.mu.Lock()
		r.sess.sizes[r.virtual()] = textSize{version: st.Version, size: int64(len(text))}
		r.sess.mu.Unlock()
	}
	return text, err
}
