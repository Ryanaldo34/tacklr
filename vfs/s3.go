package vfs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// S3API is the subset of an S3-compatible API used by the S3 provider.
// Hosts pass awss3.API{Client: c} (package vfs/awss3) or their own adapter.
type S3API interface {
	Head(ctx context.Context, bucket, key string) (S3Object, error)
	// Get opens n bytes of the object from off. n < 0 opens the whole
	// object (off is 0); n is never 0.
	Get(ctx context.Context, bucket, key string, off, n int64) (io.ReadCloser, error)
	Put(ctx context.Context, bucket, key string, body []byte) error
	Delete(ctx context.Context, bucket, key string) error
	// List returns object keys and "directory" prefixes under prefix (delimiter "/").
	// prefix should end with "/" when listing a directory, or be the full key prefix.
	List(ctx context.Context, bucket, prefix string) (keys []string, dirs []string, err error)
}

// S3Object is the metadata Head returns for one object.
type S3Object struct {
	Size        int64
	ModTime     time.Time
	ContentType string // empty if unknown
	// ETag changes whenever the object's content changes.
	ETag string
}

// s3Provider mounts a bucket (+ optional key prefix). Unexported fields keep
// credentials and pool handles off the public surface.
type s3Provider struct {
	api    S3API
	bucket string
	prefix string // no leading or trailing slash; may be empty
}

// keyOf is the key of a clean relative name. The mount root's key is the
// prefix itself.
func (p s3Provider) keyOf(rel string) string {
	switch {
	case rel == "":
		return p.prefix
	case p.prefix == "":
		return rel
	}
	return p.prefix + "/" + rel
}

// dirPrefix is the list prefix of the directory at key: key with a trailing
// slash, or empty for the root of a bucket.
func dirPrefix(key string) string {
	if key == "" {
		return ""
	}
	return key + "/"
}

// Stat implements Provider. A key with no object is a directory when
// keys (a marker of its own, or children) are under it.
func (p s3Provider) Stat(ctx context.Context, name string) (FileInfo, error) {
	key := p.keyOf(name)
	obj, err := p.api.Head(ctx, p.bucket, key)
	if err == nil {
		base := path.Base(key)
		return FileInfo{
			Name:      base,
			Size:      obj.Size,
			ModTime:   obj.ModTime,
			MediaType: mediaTypeOf(obj.ContentType, base, nil),
			Version:   obj.ETag,
		}, nil
	}
	if !errors.Is(err, ErrNotExist) {
		return FileInfo{}, err
	}
	keys, dirs, err := p.api.List(ctx, p.bucket, key+"/")
	if err != nil {
		return FileInfo{}, err
	}
	if len(keys) == 0 && len(dirs) == 0 {
		return FileInfo{}, ErrNotExist
	}
	return FileInfo{Name: path.Base(key), IsDir: true}, nil
}

// Put implements Provider with one Put of the whole object.
func (p s3Provider) Put(ctx context.Context, name string, data []byte) error {
	return p.api.Put(ctx, p.bucket, p.keyOf(name), data)
}

// Open implements Provider.
func (p s3Provider) Open(ctx context.Context, name string) (File, error) {
	fi, err := p.Stat(ctx, name)
	if err != nil {
		return nil, err
	}
	if fi.IsDir {
		return nil, fmt.Errorf("%w: %s", ErrIsDir, name)
	}
	key := p.keyOf(name)
	return newRemoteFile(ctx, fi, func(ctx context.Context, off, n int64) (io.ReadCloser, error) {
		return p.api.Get(ctx, p.bucket, key, off, n)
	}), nil
}

// ReadDir implements Provider. It lists first, and stats only a prefix
// with nothing under it, which is a file, a missing path or an empty root.
func (p s3Provider) ReadDir(ctx context.Context, name string) ([]DirEntry, error) {
	prefix := dirPrefix(p.keyOf(name))
	keys, dirs, err := p.api.List(ctx, p.bucket, prefix)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 && len(dirs) == 0 && name != "" {
		st, err := p.Stat(ctx, name)
		if err == nil && !st.IsDir {
			err = ErrNotDir
		}
		return nil, err
	}
	seen := make(map[string]DirEntry, len(keys)+len(dirs))
	for _, k := range append(dirs, keys...) {
		name, dir := strings.CutSuffix(strings.TrimPrefix(k, prefix), "/")
		if _, ok := seen[name]; ok || name == "" {
			continue
		}
		seen[name] = DirEntry{Name: name, IsDir: dir}
	}
	return slices.Collect(maps.Values(seen)), nil
}

// Remove implements Provider: an object, or a directory with nothing under
// it but its marker.
func (p s3Provider) Remove(ctx context.Context, name string) error {
	st, err := p.Stat(ctx, name)
	if err != nil {
		return err
	}
	key := p.keyOf(name)
	if !st.IsDir {
		return p.api.Delete(ctx, p.bucket, key)
	}
	keys, dirs, err := p.api.List(ctx, p.bucket, key+"/")
	if err != nil {
		return err
	}
	if len(dirs) > 0 || slices.ContainsFunc(keys, func(k string) bool { return k != key+"/" }) {
		return fmt.Errorf("vfs: directory not empty")
	}
	return p.api.Delete(ctx, p.bucket, key+"/")
}

// MkdirAll implements Provider with a zero-byte marker object for each
// missing directory.
func (p s3Provider) MkdirAll(ctx context.Context, name string) error {
	_, err := mkdirs(ctx, "", name,
		func(ctx context.Context, parent, name string) (string, bool, error) {
			rel := path.Join(parent, name)
			st, err := p.Stat(ctx, rel)
			return rel, st.IsDir, err
		},
		func(ctx context.Context, parent, name string) (string, error) {
			rel := path.Join(parent, name)
			return rel, p.api.Put(ctx, p.bucket, p.keyOf(rel)+"/", nil)
		})
	return err
}

// S3 opens providers that share one S3API client (HTTP pool).
// defaultBucket is used when the binding omits params["bucket"].
func S3(client S3API, defaultBucket string) Open {
	return bucket(client, "bucket", defaultBucket)
}

// Blob opens Azure Blob providers that share one S3API client (HTTP pool).
// The object model matches S3: a container is the bucket, blob names are
// keys, and delimiter "/" listing gives virtual directories.
// defaultContainer is used when the binding omits params["container"].
func Blob(client S3API, defaultContainer string) Open {
	return bucket(client, "container", defaultContainer)
}

// bucket opens the bucket the binding's param names, else def, under the
// binding's "prefix", a slash-separated path.
func bucket(client S3API, param, def string) Open {
	return func(_ context.Context, _ string, b mount.Binding) (Provider, error) {
		if client == nil {
			return nil, fmt.Errorf("vfs: client required")
		}
		name := cmp.Or(b.Params[param], def)
		if name == "" {
			return nil, fmt.Errorf("vfs: %s required", param)
		}
		prefix := strings.Trim(b.Params["prefix"], "/")
		if prefix != "" && !fs.ValidPath(prefix) {
			return nil, fmt.Errorf("%w: prefix %q", ErrInvalidPath, prefix)
		}
		return s3Provider{api: client, bucket: name, prefix: prefix}, nil
	}
}
