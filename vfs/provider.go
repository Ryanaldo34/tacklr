package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"
	"time"
)

// Provider is a backend attached at a virtual mount point: path I/O
// relative to the provider root. The Open that builds a provider checks
// that its root is a directory it can reach.
//
// A MountSession Route is the only caller, and it checks each call first,
// so a provider does not check again: a name is clean, slash-separated and
// relative ("" is the root; no segment is "." or ".."), the context had not
// ended at Route, a Put, Remove or MkdirAll never names the root, and it
// reaches only a writable mount.
//
// Treat provider values as immutable after Tree mounts them.
type Provider interface {
	Stat(ctx context.Context, name string) (FileInfo, error)
	// Open opens a file for reading. A directory is ErrIsDir.
	Open(ctx context.Context, name string) (File, error)
	// Put writes data as the whole file.
	Put(ctx context.Context, name string, data []byte) error
	ReadDir(ctx context.Context, name string) ([]DirEntry, error)
	Remove(ctx context.Context, name string) error
	MkdirAll(ctx context.Context, name string) error
}

// File is an open read handle. Read streams the file from its start, and
// ReadAt reads at an offset without moving Read. Stat is the file as it
// was opened.
type File interface {
	io.ReadCloser
	io.ReaderAt
	Stat() FileInfo
}

// FileInfo describes a file or directory (agent-safe: no host paths).
//
// MediaType is the provider's classification of a file (never a host path).
// Empty on directories. On files, providers must set it: a concrete type
// (text/markdown, image/png, …) or application/octet-stream when unknown.
// OpenDocument does not sniff; it only looks up a codec for this value.
type FileInfo struct {
	Name      string
	Size      int64
	Mode      fs.FileMode
	ModTime   time.Time
	IsDir     bool
	MediaType string
	// Version changes whenever the file's content changes (an ETag, a
	// content tag, or size+mtime+inode on disk). Empty when the backend
	// cannot tell; callers then read the content to detect a change.
	Version string
}

// DirEntry is a single directory entry.
type DirEntry struct {
	Name  string
	IsDir bool
	// Type is the file mode bits (same as fs.DirEntry.Type).
	Type fs.FileMode
}

// memFile is a File over bytes already read.
type memFile struct {
	*bytes.Reader
	info FileInfo
}

func (f memFile) Stat() FileInfo { return f.info }
func (memFile) Close() error     { return nil }

// readAll reads r to its end, up to MaxReadFileBytes. size is what the
// source reported (0 or less when it did not): over the cap, nothing is
// read.
func readAll(r io.Reader, size int64) ([]byte, error) {
	if size > MaxReadFileBytes {
		return nil, errFileExceeds(MaxReadFileBytes)
	}
	var buf bytes.Buffer
	buf.Grow(int(max(size, 0)))
	if _, err := buf.ReadFrom(io.LimitReader(r, MaxReadFileBytes+1)); err != nil {
		return nil, err
	}
	if buf.Len() > MaxReadFileBytes {
		return nil, errFileExceeds(MaxReadFileBytes)
	}
	return buf.Bytes(), nil
}

// mkdirs makes each missing directory of rel, a path under root, in turn
// and returns the last. child finds the entry name under parent and
// whether it is a directory (ErrNotExist when there is none); mkdir makes
// it.
func mkdirs[T any](ctx context.Context, root T, rel string,
	child func(ctx context.Context, parent T, name string) (T, bool, error),
	mkdir func(ctx context.Context, parent T, name string) (T, error),
) (T, error) {
	cur := root
	if rel == "" {
		return cur, nil
	}
	for part := range strings.SplitSeq(rel, "/") {
		next, isDir, err := child(ctx, cur, part)
		switch {
		case err == nil && !isDir:
			return cur, fmt.Errorf("%w: %q", ErrNotDir, part)
		case err == nil:
			cur = next
		case !errors.Is(err, ErrNotExist):
			return cur, err
		default:
			if cur, err = mkdir(ctx, cur, part); err != nil {
				return cur, err
			}
		}
	}
	return cur, nil
}
