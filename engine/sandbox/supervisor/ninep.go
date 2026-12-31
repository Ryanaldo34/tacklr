package supervisor

import (
	"context"
	"errors"
	"io"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/hugelgupf/p9/fsimpl/readdir"
	"github.com/hugelgupf/p9/fsimpl/templatefs"
	"github.com/hugelgupf/p9/linux"
	"github.com/hugelgupf/p9/p9"

	"github.com/ryanaldo34/tacklr/credential"
	wire "github.com/ryanaldo34/tacklr/engine/internal/wire/sandbox"
	"github.com/ryanaldo34/tacklr/vfs"
)

// workspaceRoot is where the guest's /workspace starts in the vfs: the
// guest's /workspace/work/a.txt is /workspace/work/a.txt of the tree.
const workspaceRoot = "/workspace"

// v9fsMagic is the file system type that statfs reports for a 9P mount.
const v9fsMagic = 0x01021997

// errnos are the errnos of the vfs errors, in the order they are checked.
// Any other error is EIO.
var errnos = []struct {
	err   error
	errno linux.Errno
}{
	{credential.ErrExpired, linux.EKEYEXPIRED},
	{vfs.ErrNotExist, linux.ENOENT},
	{vfs.ErrNotMounted, linux.ENOENT},
	{vfs.ErrReadOnly, linux.EROFS},
	{vfs.ErrPermission, linux.EACCES},
	{vfs.ErrExist, linux.EEXIST},
	{vfs.ErrNotEmpty, linux.ENOTEMPTY},
	{vfs.ErrIsDir, linux.EISDIR},
	{vfs.ErrNotDir, linux.ENOTDIR},
	{vfs.ErrTooLarge, linux.EFBIG},
	{vfs.ErrInvalidPath, linux.EINVAL},
	{vfs.ErrNotSupported, linux.ENOTSUP},
}

// errno is the errno of a vfs error of the guest path p, or nil. An
// expired credential records p's folder (expire).
func (w *workspace) errno(p string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, credential.ErrExpired) {
		w.expire(p)
	}
	for _, e := range errnos {
		if errors.Is(err, e.err) {
			return e.errno
		}
	}
	return linux.EIO
}

// expire records the folder of the guest path p, its first segment, as
// one whose credentials expired, and signals expired.
func (w *workspace) expire(p string) {
	folder, _, _ := strings.Cut(strings.TrimPrefix(p, "/"), "/")
	w.mu.Lock()
	defer w.mu.Unlock()
	if !slices.Contains(w.lapsed, folder) {
		w.lapsed = append(w.lapsed, folder)
	}
	select {
	case w.expired <- struct{}{}:
	default:
	}
}

// takeExpired is the folders whose credentials expired in the run, and
// drops their signal.
func (w *workspace) takeExpired() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case <-w.expired:
	default:
	}
	out := w.lapsed
	w.lapsed = nil
	return out
}

// workspace serves one guest's /workspace over 9P2000.L from its session's
// tree, through vfs.Files, so the guest reaches only the tree. Every file
// is the agent user's. The fids that write one file share one open file:
// a truncate and the writes of each fid change the same bytes, and the
// last close writes them back. When the p9 server's Handle returns, it has
// closed every fid the guest left open, which writes each file back.
type workspace struct {
	// ctx is the context of each vfs call: the stream's, in the trace of
	// the run that goes on (inRun).
	ctx atomic.Pointer[context.Context]

	// expired gets a signal when a credential expires; the relay then
	// stops the run.
	expired chan struct{}

	// mu guards files, paths, writers and lapsed, the folders whose
	// credentials expired in the run. A writer opens outside it.
	mu      sync.Mutex
	files   vfs.Files
	paths   map[string]uint64
	writers map[string]*writer
	lapsed  []string
}

// writer is the open file that the writing fids of one path share: open
// opens it once, for the first fid, and gives every fid its result. refs,
// which mu guards, counts the fids.
type writer struct {
	open func() (*vfs.OpenFile, error)
	refs int
}

// newWorkspace serves files. ctx is the context of each vfs call until a
// run's (inRun).
func newWorkspace(ctx context.Context, files vfs.Files) *workspace {
	w := &workspace{files: files, paths: map[string]uint64{}, writers: map[string]*writer{}, expired: make(chan struct{}, 1)}
	w.inRun(ctx)
	return w
}

// inRun starts a run: ctx, the run's, is the context of each later vfs
// call, and the run has no lapsed credentials yet.
func (w *workspace) inRun(ctx context.Context) {
	w.ctx.Store(&ctx)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lapsed = nil
	select {
	case <-w.expired:
	default:
	}
}

// context is the context of a vfs call now.
func (w *workspace) context() context.Context {
	return *w.ctx.Load()
}

// serve serves files from now on. A file open already stays on the tree it
// opened on.
func (w *workspace) serve(files vfs.Files) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.files = files
}

// tree is the tree that w serves now.
func (w *workspace) tree() vfs.Files {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.files
}

// Attach returns the root of /workspace.
func (w *workspace) Attach() (p9.File, error) {
	return &node{w: w, path: "/"}, nil
}

// qid is the QID of the file at p: one path number for each path.
func (w *workspace) qid(p string, dir bool) p9.QID {
	w.mu.Lock()
	defer w.mu.Unlock()
	id, ok := w.paths[p]
	if !ok {
		id = uint64(len(w.paths)) + 1
		w.paths[p] = id
	}
	if dir {
		return p9.QID{Type: p9.TypeDir, Path: id}
	}
	return p9.QID{Type: p9.TypeRegular, Path: id}
}

// stat is the vfs stat of the guest path p, with the size of its writer
// when one is open.
func (w *workspace) stat(p string) (vfs.FileInfo, error) {
	st, err := w.tree().Stat(w.context(), path.Join(workspaceRoot, p))
	if err != nil {
		return vfs.FileInfo{}, err
	}
	w.mu.Lock()
	open := w.writers[p]
	w.mu.Unlock()
	if open == nil {
		return st, nil
	}
	if file, err := open.open(); err == nil {
		st.Size = file.Size()
	}
	return st, nil
}

// openWriter takes a reference on the writer of p, which the first opens
// with mode.
func (w *workspace) openWriter(p string, mode vfs.OpenMode) (*vfs.OpenFile, error) {
	w.mu.Lock()
	open := w.writers[p]
	if open == nil {
		files, ctx := w.files, w.context()
		open = &writer{open: sync.OnceValues(func() (*vfs.OpenFile, error) {
			return files.Open(ctx, path.Join(workspaceRoot, p), mode)
		})}
		w.writers[p] = open
	}
	open.refs++
	w.mu.Unlock()
	file, err := open.open()
	if err != nil {
		_ = w.release(p)
		return nil, err
	}
	return file, nil
}

// release drops a reference on the writer of p. The last one closes its
// file, which writes it back.
func (w *workspace) release(p string) error {
	w.mu.Lock()
	open := w.writers[p]
	open.refs--
	last := open.refs == 0
	if last {
		delete(w.writers, p)
	}
	w.mu.Unlock()
	if file, err := open.open(); last && err == nil {
		return file.Close(w.context())
	}
	return nil
}

// node is one fid of /workspace: a path, and what the fid opened.
type node struct {
	templatefs.NotImplementedFile
	templatefs.NoopRenamed

	w    *workspace
	path string

	read    *vfs.OpenFile
	write   *vfs.OpenFile
	entries []vfs.DirEntry
}

// child is the guest path of name in n.
func (n *node) child(name string) string {
	return path.Join(n.path, name)
}

func (n *node) Walk(names []string) ([]p9.QID, p9.File, error) {
	p := n.path
	qids := make([]p9.QID, 0, len(names))
	for _, name := range names {
		p = path.Join(p, name)
		st, err := n.w.stat(p)
		if err != nil {
			return nil, nil, n.w.errno(p, err)
		}
		qids = append(qids, n.w.qid(p, st.IsDir))
	}
	return qids, &node{w: n.w, path: p}, nil
}

func (n *node) StatFS() (p9.FSStat, error) {
	return p9.FSStat{Type: v9fsMagic, BlockSize: 4096, Blocks: 1 << 30, BlocksFree: 1 << 30, BlocksAvailable: 1 << 30, Files: 1 << 30, FilesFree: 1 << 30, NameLength: 255}, nil
}

func (n *node) GetAttr(req p9.AttrMask) (p9.QID, p9.AttrMask, p9.Attr, error) {
	st, err := n.w.stat(n.path)
	if err != nil {
		return p9.QID{}, p9.AttrMask{}, p9.Attr{}, n.w.errno(n.path, err)
	}
	attr := p9.Attr{
		Mode:      p9.ModeRegular | 0o644,
		UID:       wire.GuestUID,
		GID:       wire.GuestGID,
		NLink:     1,
		Size:      uint64(max(st.Size, 0)),
		BlockSize: 4096,
		Blocks:    uint64(max(st.Size, 0)+511) / 512,
	}
	if st.IsDir {
		attr.Mode, attr.NLink, attr.Size, attr.Blocks = p9.ModeDirectory|0o755, 2, 0, 0
	}
	if !st.ModTime.IsZero() {
		sec, nsec := uint64(max(st.ModTime.Unix(), 0)), uint64(st.ModTime.Nanosecond()) //nolint:gosec // a nanosecond is not negative
		attr.MTimeSeconds, attr.MTimeNanoSeconds = sec, nsec
		attr.ATimeSeconds, attr.ATimeNanoSeconds = sec, nsec
		attr.CTimeSeconds, attr.CTimeNanoSeconds = sec, nsec
	}
	valid := p9.AttrMask{Mode: true, NLink: true, UID: true, GID: true, Size: true, Blocks: true, ATime: true, MTime: true, CTime: true}
	return n.w.qid(n.path, st.IsDir), valid, attr, nil
}

// SetAttr sets the size. It keeps the other attributes as they are: the
// tree has no owners, modes or times to set. A file that no fid writes
// and that becomes empty is not read first.
func (n *node) SetAttr(valid p9.SetAttrMask, attr p9.SetAttr) error {
	if !valid.Size {
		return nil
	}
	size := int64(min(attr.Size, vfs.MaxReadFileBytes+1)) //nolint:gosec // capped above MaxReadFileBytes
	file, err := n.w.openWriter(n.path, vfs.OpenMode{Write: true, Truncate: size == 0})
	if err != nil {
		return n.w.errno(n.path, err)
	}
	return n.w.errno(n.path, errors.Join(file.Truncate(size), n.w.release(n.path)))
}

func (n *node) Open(mode p9.OpenFlags) (p9.QID, uint32, error) {
	st, err := n.w.stat(n.path)
	if err != nil {
		return p9.QID{}, 0, n.w.errno(n.path, err)
	}
	qid := n.w.qid(n.path, st.IsDir)
	switch {
	case st.IsDir:
		n.entries, err = n.w.tree().ReadDir(n.w.context(), path.Join(workspaceRoot, n.path))
	case mode.Mode() == p9.ReadOnly:
		n.read, err = n.w.tree().Open(n.w.context(), path.Join(workspaceRoot, n.path), vfs.OpenMode{})
	default:
		n.write, err = n.w.openWriter(n.path, vfs.OpenMode{Write: true})
	}
	return qid, 0, n.w.errno(n.path, err)
}

// ReadAt reads from the fid's open file. A directory has no bytes.
func (n *node) ReadAt(p []byte, offset int64) (int, error) {
	file := n.read
	if n.write != nil {
		file = n.write
	}
	if file == nil {
		return 0, linux.EISDIR
	}
	count, err := file.ReadAt(n.w.context(), p, offset)
	if errors.Is(err, io.EOF) {
		return count, io.EOF
	}
	return count, n.w.errno(n.path, err)
}

// WriteAt writes to the fid's writer: the p9 package refuses writes to a
// fid that is not open for writing.
func (n *node) WriteAt(p []byte, offset int64) (int, error) {
	count, err := n.write.WriteAt(p, offset)
	return count, n.w.errno(n.path, err)
}

func (n *node) FSync() error {
	if n.write == nil {
		return nil
	}
	return n.w.errno(n.path, n.write.Sync(n.w.context()))
}

// Lock grants every lock: the guest is the only client of its workspace.
func (n *node) Lock(int, p9.LockType, p9.LockFlags, uint64, uint64, string) (p9.LockStatus, error) {
	return p9.LockStatusOK, nil
}

func (n *node) Create(name string, _ p9.OpenFlags, _ p9.FileMode, _ p9.UID, _ p9.GID) (p9.File, p9.QID, uint32, error) {
	p := n.child(name)
	file, err := n.w.openWriter(p, vfs.OpenMode{Write: true, Create: true})
	if err != nil {
		return nil, p9.QID{}, 0, n.w.errno(p, err)
	}
	return &node{w: n.w, path: p, write: file}, n.w.qid(p, false), 0, nil
}

func (n *node) Mkdir(name string, _ p9.FileMode, _ p9.UID, _ p9.GID) (p9.QID, error) {
	p := n.child(name)
	if err := n.w.tree().Mkdir(n.w.context(), path.Join(workspaceRoot, p)); err != nil {
		return p9.QID{}, n.w.errno(p, err)
	}
	return n.w.qid(p, true), nil
}

// RenameAt moves oldName of n to newName of newDir, another node of this
// workspace: the p9 package passes only the server's own files.
func (n *node) RenameAt(oldName string, newDir p9.File, newName string) error {
	to, _ := newDir.(*node)
	return n.w.errno(n.child(oldName), n.w.tree().Rename(n.w.context(), path.Join(workspaceRoot, n.child(oldName)), path.Join(workspaceRoot, to.child(newName))))
}

func (n *node) UnlinkAt(name string, _ uint32) error {
	return n.w.errno(n.child(name), n.w.tree().Remove(n.w.context(), path.Join(workspaceRoot, n.child(name))))
}

func (n *node) Readdir(offset uint64, count uint32) (p9.Dirents, error) {
	names := make([]string, 0, len(n.entries))
	qids := make(map[string]p9.QID, len(n.entries))
	for _, e := range n.entries {
		names = append(names, e.Name)
		qids[e.Name] = n.w.qid(n.child(e.Name), e.IsDir)
	}
	return readdir.Readdir(offset, count, names, qids)
}

// Close closes what the fid opened. Closing the last writer of a file
// writes it back.
func (n *node) Close() error {
	switch {
	case n.read != nil:
		return n.w.errno(n.path, n.read.Close(n.w.context()))
	case n.write != nil:
		return n.w.errno(n.path, n.w.release(n.path))
	}
	return nil
}
