package vfs

import (
	"context"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// MaxReadFileBytes caps full-file reads and writes.
const MaxReadFileBytes = 32 << 20

// MountSession groups providers for one session. Route returns the provider
// for a path. The provider reads, writes, and returns the error.
// Tree creates the session and mounts /workspace. Its mounts and codecs are
// set before Tree (or OpenVFS.WithCodecs) returns it and not changed after.
// It caches the size of each document's text by path and Version, so a
// stat decodes a document once for each version.
type MountSession struct {
	mounts map[string]mountEntry
	codecs codecRegistry

	mu    sync.Mutex
	sizes map[string]textSize
}

// textSize is the size of a document's text at a version of its file.
type textSize struct {
	version string
	size    int64
}

// mountEntry is the backend of one member, by its name under /workspace.
type mountEntry struct {
	provider Provider
	readOnly bool
}

// memberEntries lists the /workspace/<name> backends.
func (m *MountSession) memberEntries() []DirEntry {
	out := make([]DirEntry, 0, len(m.mounts))
	for _, name := range slices.Sorted(maps.Keys(m.mounts)) {
		out = append(out, DirEntry{Name: name, IsDir: true})
	}
	return out
}

// Route is the provider for one virtual path. MountSession only chooses it.
// The provider does the file work and returns its own errors.
type Route struct {
	provider Provider
	readOnly bool
	point    string
	rel      string
	sess     *MountSession
	err      error
}

// Route returns the provider mounted at virtualPath.
// A failed lookup is stored on Route and returned by the file methods.
func (m *MountSession) Route(ctx context.Context, virtualPath string) Route {
	if err := ctx.Err(); err != nil {
		return Route{err: err}
	}
	rt, err := m.lookup(virtualPath)
	if err != nil {
		return Route{err: err}
	}
	rt.sess = m
	return rt
}

func (r Route) virtual() string {
	return path.Join(r.point, r.rel)
}

// lookup routes virtualPath, an absolute path with no backslash or NUL:
// the root and /workspace hold the members, and /workspace/<name>/… is
// the member's. A name that is no member is a missing entry of
// /workspace.
func (m *MountSession) lookup(virtualPath string) (Route, error) {
	if !path.IsAbs(virtualPath) || strings.ContainsAny(virtualPath, "\\\x00") {
		return Route{}, ErrInvalidPath
	}
	cleaned := path.Clean(virtualPath)
	if cleaned == "/" {
		return Route{point: cleaned}, nil
	}
	rest, ok := strings.CutPrefix(cleaned, mount.WorkspacePoint)
	if !ok || (rest != "" && rest[0] != '/') {
		return Route{}, ErrNotMounted
	}
	if rest == "" {
		return Route{point: cleaned}, nil
	}
	name, rel, _ := strings.Cut(rest[1:], "/")
	ent, ok := m.mounts[name]
	if !ok {
		return Route{point: mount.WorkspacePoint, rel: rest[1:]}, nil
	}
	return Route{provider: ent.provider, readOnly: ent.readOnly, point: mount.WorkspacePoint + "/" + name, rel: rel}, nil
}
