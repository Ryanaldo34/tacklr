package vfs

import (
	"cmp"
	"context"
	"path"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// MaxReadFileBytes caps full-file reads and writes.
const MaxReadFileBytes = 32 << 20 // 32 MiB

// MountSession groups providers for one session. Route returns the provider
// for a path. The provider reads, writes, and returns the error.
// Tree creates the session and mounts /workspace. Its mounts and codecs are
// set before Tree (or OpenVFS.WithCodecs) returns it and not changed after.
// The agent harness only borrows the pointer.
type MountSession struct {
	mounts map[string]mountEntry
	codecs *ContentRegistry
}

// Codecs is the registry the session reads documents with.
func (m *MountSession) Codecs() *ContentRegistry {
	return m.codecs
}

type mountEntry struct {
	provider Provider
	spec     MountSpec
}

// SpecAt returns the MountSpec for the backend that owns virtualPath.
func (m *MountSession) SpecAt(virtualPath string) (MountSpec, error) {
	rt, err := m.lookup(virtualPath)
	if err != nil {
		return MountSpec{}, err
	}
	if rt.provider == nil {
		return MountSpec{}, ErrNotMounted
	}
	return rt.spec, nil
}

// memberEntries lists the /workspace/<name> backends. Tree mounts every
// backend at exactly that depth.
func (m *MountSession) memberEntries() []DirEntry {
	prefix := mount.WorkspacePoint + "/"
	out := make([]DirEntry, 0, len(m.mounts))
	for mp := range m.mounts {
		out = append(out, DirEntry{Name: strings.TrimPrefix(mp, prefix), IsDir: true})
	}
	slices.SortFunc(out, func(a, b DirEntry) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

// Route is the provider for one virtual path. MountSession only chooses it.
// The provider does the file work and returns its own errors.
type Route struct {
	provider Provider
	spec     MountSpec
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

func (m *MountSession) lookup(virtualPath string) (Route, error) {
	cleaned, err := CleanPath(virtualPath)
	if err != nil {
		return Route{}, err
	}
	var bestPoint string
	var best mountEntry
	found := false
	for mp, ent := range m.mounts {
		if mp != "/" && cleaned != mp && !strings.HasPrefix(cleaned, mp+"/") {
			continue
		}
		if !found || len(mp) > len(bestPoint) {
			bestPoint, best, found = mp, ent, true
		}
	}
	if found {
		return Route{
			provider: best.provider,
			spec:     best.spec,
			point:    bestPoint,
			rel:      strings.TrimPrefix(strings.TrimPrefix(cleaned, bestPoint), "/"),
		}, nil
	}
	if cleaned == "/" || cleaned == mount.WorkspacePoint {
		return Route{point: cleaned}, nil
	}
	if !m.hasWorkspace() {
		return Route{}, ErrNotMounted
	}
	if strings.HasPrefix(cleaned, mount.WorkspacePoint+"/") {
		return Route{
			point: mount.WorkspacePoint,
			rel:   strings.TrimPrefix(cleaned, mount.WorkspacePoint+"/"),
		}, nil
	}
	return Route{}, ErrNotMounted
}

func (m *MountSession) hasWorkspace() bool {
	prefix := mount.WorkspacePoint + "/"
	for mp := range m.mounts {
		if mp == mount.WorkspacePoint || strings.HasPrefix(mp, prefix) {
			return true
		}
	}
	return false
}
