package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	gw "github.com/ryanaldo34/tacklr/internal/wire/gateway"
)

// call is one file call of a remote mount: c, with data a write's bytes,
// and its result, with a read's bytes. Its error is the vfs error of a
// call that failed.
type call func(ctx context.Context, c gw.FileCall, data []byte) (gw.FileResult, []byte, error)

// callProvider is a remote mount whose operations are calls: base, with
// the operation and the path. Its Open reads ahead the first ahead bytes.
type callProvider struct {
	call  call
	base  gw.FileCall
	ahead int64
}

// do calls op on name, with data a write's bytes.
func (p callProvider) do(ctx context.Context, op, name string, data []byte) (gw.FileResult, []byte, error) {
	c := p.base
	c.Op, c.Path = op, name
	return p.call(ctx, c, data)
}

// Stat implements Provider.
func (p callProvider) Stat(ctx context.Context, name string) (FileInfo, error) {
	r, _, err := p.do(ctx, gw.OpStat, name, nil)
	return FileInfo(r.Info), err
}

// Open implements Provider: each window of its reads is one read call,
// and the first, which Open makes with the first ahead bytes, names the
// size of the file as the far side opened it (a Google Doc's is the size
// of its API's JSON, not its stat's).
func (p callProvider) Open(ctx context.Context, name string) (File, error) {
	st, err := p.Stat(ctx, name)
	if err != nil {
		return nil, err
	}
	fetch := func(ctx context.Context, off, n int64) (io.ReadCloser, error) {
		c := p.base
		c.Op, c.Path, c.Off, c.N = gw.OpRead, name, off, n
		_, data, err := p.call(ctx, c, nil)
		return io.NopCloser(bytes.NewReader(data)), err
	}
	c := p.base
	c.Op, c.Path, c.N = gw.OpRead, name, p.ahead
	r, win, err := p.call(ctx, c, nil)
	if err != nil {
		return nil, err
	}
	st.Size = r.Size
	return &remoteFile{info: st, win: win, fetch: fetch}, nil
}

// Put implements Provider.
func (p callProvider) Put(ctx context.Context, name string, data []byte) error {
	_, _, err := p.do(ctx, gw.OpWrite, name, data)
	return err
}

// ReadDir implements Provider.
func (p callProvider) ReadDir(ctx context.Context, name string) ([]DirEntry, error) {
	r, _, err := p.do(ctx, gw.OpList, name, nil)
	ents := make([]DirEntry, len(r.Entries))
	for i, e := range r.Entries {
		ents[i] = DirEntry(e)
	}
	return ents, err
}

// Remove implements Provider.
func (p callProvider) Remove(ctx context.Context, name string) error {
	_, _, err := p.do(ctx, gw.OpRemove, name, nil)
	return err
}

// MkdirAll implements Provider.
func (p callProvider) MkdirAll(ctx context.Context, name string) error {
	_, _, err := p.do(ctx, gw.OpMkdir, name, nil)
	return err
}

// cached is next, keeping the results of its stats and lists: each other
// call but a read drops them all and starts a generation, and a result
// asked for in an earlier generation is not kept, so a stat that raced a
// change cannot outlive it.
func cached(next call) call {
	var mu sync.Mutex
	var gen uint64
	known := map[gw.FileCall]gw.FileResult{}
	return func(ctx context.Context, c gw.FileCall, data []byte) (gw.FileResult, []byte, error) {
		switch c.Op {
		case gw.OpRead:
			return next(ctx, c, data)
		case gw.OpStat, gw.OpList:
		default:
			defer func() {
				mu.Lock()
				defer mu.Unlock()
				gen++
				clear(known)
			}()
			return next(ctx, c, data)
		}
		mu.Lock()
		r, ok := known[c]
		asked := gen
		mu.Unlock()
		if ok {
			return r, nil, nil
		}
		r, _, err := next(ctx, c, nil)
		mu.Lock()
		defer mu.Unlock()
		if err == nil && gen == asked {
			known[c] = r
		}
		return r, nil, err
	}
}

// Host opens a folder the agent host serves, whose calls ask sends to the
// session runtime, which asks the agent host: the file gateway mounts one
// for each binding of kind mount.ProviderHost. Each call carries the
// folder's binding, so the agent host keeps nothing between calls. A call
// the agent host answered with an error fails with it as the vfs error it
// was there. Its folders share one cache of stats and listings, which any
// change clears, and their Open reads nothing ahead: the gateway opens a
// file again for each range it serves.
func Host(ask func(ctx context.Context, c gw.FileCall, data []byte) (gw.FileResult, []byte, error)) Open {
	asked := cached(func(ctx context.Context, c gw.FileCall, data []byte) (gw.FileResult, []byte, error) {
		r, out, err := ask(ctx, c, data)
		if err == nil && r.Error != nil {
			err = errorFrom(*r.Error)
		}
		return r, out, err
	})
	return func(_ context.Context, slot Slot) (Provider, error) {
		b := slot.Binding
		return callProvider{call: asked, base: gw.FileCall{Mount: slot.Name, Binding: &b}}, nil
	}
}

// Serve answers c, a call of the folder open opens for slot, with data a
// write's bytes, in a span of its own (tacklr.vfs.serve.<op>): its
// result, with a read's bytes, which are the N bytes from Off the file
// has. A call that fails is answered with its error (ErrorOf). No open,
// or an open with no provider, is ErrNotMounted.
func Serve(ctx context.Context, open Open, slot Slot, c gw.FileCall, data []byte) (gw.FileResult, []byte) {
	ctx, span := telemetry.Tracer().Start(ctx, spanPrefix+"serve."+c.Op, trace.WithAttributes(attribute.String(attrMount, slot.Name)))
	var r gw.FileResult
	var out []byte
	var p Provider
	var err error
	if open != nil {
		p, err = open(ctx, slot)
	}
	if err == nil && p == nil {
		err = ErrNotMounted
	}
	if err == nil {
		switch c.Op {
		case gw.OpStat:
			var st FileInfo
			st, err = p.Stat(ctx, c.Path)
			r.Info = gw.FileInfo(st)
		case gw.OpList:
			var ents []DirEntry
			ents, err = p.ReadDir(ctx, c.Path)
			for _, e := range ents {
				r.Entries = append(r.Entries, gw.DirEntry(e))
			}
		case gw.OpRead:
			r.Size, out, err = serveRead(ctx, p, c)
		case gw.OpWrite:
			err = p.Put(ctx, c.Path, data)
		case gw.OpMkdir:
			err = p.MkdirAll(ctx, c.Path)
		case gw.OpRemove:
			err = p.Remove(ctx, c.Path)
		default:
			err = fmt.Errorf("%w: no file operation %q", ErrNotSupported, c.Op)
		}
	}
	endSpan(span, err)
	if err != nil {
		telemetry.EmitEvent(ctx, eventFailed, attribute.String(eventAttrPath, c.Path), attribute.String(telemetry.EventAttrError, err.Error()))
		e := ErrorOf(err)
		return gw.FileResult{Error: &e}, nil
	}
	return r, out
}

// serveRead is the size of the file c names as it opens on p, and the
// bytes it has of the N from Off, which end at its size at most: a read
// of all of them is whole even with io.EOF, and a read short of them
// failed.
func serveRead(ctx context.Context, p Provider, c gw.FileCall) (int64, []byte, error) {
	f, err := p.Open(ctx, c.Path)
	if err != nil {
		return 0, nil, err
	}
	defer f.Close()
	size := f.Stat().Size
	buf := make([]byte, max(min(c.N, size-c.Off), 0))
	n, err := f.ReadAt(ctx, buf, c.Off)
	if n == len(buf) {
		err = nil
	}
	return size, buf[:n], err
}

// ErrorOf is err as a file call's error crosses the file gateway's links:
// its code (ErrorCode), or CodeExpired with the folders whose credentials
// lapsed for a *credential.Expired, and its message.
func ErrorOf(err error) gw.Error {
	e := gw.Error{Code: ErrorCode(err), Message: err.Error()}
	if exp, ok := errors.AsType[*credential.Expired](err); ok {
		e.Code, e.Expired = gw.CodeExpired, exp.Credentials
	}
	return e
}

// errorFrom is the vfs error e was where it failed: the sentinel error of
// its code, a *credential.Expired, or an error with its message.
func errorFrom(e gw.Error) error {
	if e.Code == gw.CodeExpired {
		return &credential.Expired{Credentials: e.Expired}
	}
	for _, s := range coded {
		if s.Error() == e.Code {
			return fmt.Errorf("%w%s", s, strings.TrimPrefix(e.Message, e.Code))
		}
	}
	return errors.New(e.Message)
}
