package vfs_test

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/adapters"
)

// filesSession is a work mount with a note, a Latin-1 note, a binary file,
// text and binary files past MaxReadFileBytes, a Word document and a
// document that does not decode, and a read-only mount.
func filesSession(t *testing.T) (*vfs.MountSession, vfs.Files) {
	t.Helper()
	dir, ro := t.TempDir(), t.TempDir()
	for name, body := range map[string]string{
		"note.txt":    "hello\n",
		"latin1.txt":  "caf\xe9",
		"blob.bin":    "a\x00b\x00c",
		"broken.docx": "not a zip",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644))
	}
	for _, name := range []string{"big.bin", "big.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o644))
		require.NoError(t, os.Truncate(filepath.Join(dir, name), vfs.MaxReadFileBytes+1))
	}
	ms, err := vfs.Tree(
		vfs.At("work", vfs.Local(dir)),
		vfs.At("ro", vfs.Local(ro)).ReadOnly(),
	).WithCodecs(adapters.Codecs()...)(t.Context(), t.Name(), vfs.Request{})
	require.NoError(t, err)
	spec := wordDocument(t, `<w:p><w:pPr><w:pStyle w:val="Heading1"/></w:pPr><w:r><w:t>Title</w:t></w:r></w:p><w:p><w:r><w:t>text</w:t></w:r></w:p>`)
	require.NoError(t, ms.Route(t.Context(), "/workspace/work/Spec.docx").WriteFile(t.Context(), spec))
	return ms, vfs.NewFiles(ms)
}

func readAll(t *testing.T, o *vfs.OpenFile) string {
	t.Helper()
	buf := make([]byte, o.Size()+8)
	n, err := o.ReadAt(t.Context(), buf, 0)
	require.ErrorIs(t, err, io.EOF)
	return string(buf[:n])
}

func TestFiles_writesPlainTextAtOffsetsAndKeepsItOnClose(t *testing.T) {
	ms, files := filesSession(t)
	ctx := t.Context()

	created, err := files.Open(ctx, "/workspace/work/new.txt", vfs.OpenMode{Write: true, Create: true})
	require.NoError(t, err)
	_, err = created.WriteAt([]byte("hello"), 0)
	require.NoError(t, err)
	_, err = created.WriteAt([]byte("J"), 0)
	require.NoError(t, err)
	require.NoError(t, created.Close(ctx))
	appended, err := files.Open(ctx, "/workspace/work/new.txt", vfs.OpenMode{Write: true})
	require.NoError(t, err)
	_, err = appended.WriteAt([]byte("!"), 5)
	require.NoError(t, err)
	require.NoError(t, appended.Sync(ctx))
	require.NoError(t, appended.Truncate(3))
	require.NoError(t, appended.Truncate(5))
	require.NoError(t, appended.Close(ctx))
	truncated, err := files.Open(ctx, "/workspace/work/note.txt", vfs.OpenMode{Truncate: true})
	require.NoError(t, err)
	require.NoError(t, truncated.Close(ctx))

	data, err := ms.Route(ctx, "/workspace/work/new.txt").ReadFile(ctx)
	require.NoError(t, err)
	require.Equal(t, "Jel\x00\x00", string(data))
	note, err := ms.Route(ctx, "/workspace/work/note.txt").ReadFile(ctx)
	require.NoError(t, err)
	require.Empty(t, note)
}

func TestFiles_readsADocumentAsItsProjectedText(t *testing.T) {
	_, files := filesSession(t)
	ctx := t.Context()

	st, err := files.Stat(ctx, "/workspace/work/Spec.docx")
	require.NoError(t, err)
	doc, err := files.Open(ctx, "/workspace/work/Spec.docx", vfs.OpenMode{})
	require.NoError(t, err)

	head := make([]byte, 2)
	_, headErr := doc.ReadAt(ctx, head, 0)
	_, pastEndErr := doc.ReadAt(ctx, head, st.Size)
	text := readAll(t, doc)
	require.Contains(t, text, "Title")
	require.Equal(t, int64(len(text)), st.Size)
	require.NoError(t, headErr)
	require.Equal(t, text[:2], string(head))
	require.ErrorIs(t, pastEndErr, io.EOF)
	require.NoError(t, doc.Close(ctx))
}

func TestFiles_readsAndWritesEveryFileThatIsNotADocumentAsItsBytes(t *testing.T) {
	ms, files := filesSession(t)
	ctx := t.Context()
	latin1, err := files.Stat(ctx, "/workspace/work/latin1.txt")
	require.NoError(t, err)
	big, err := files.Stat(ctx, "/workspace/work/big.txt")
	require.NoError(t, err)
	bigFile, err := files.Open(ctx, "/workspace/work/big.txt", vfs.OpenMode{})
	require.NoError(t, err)
	bin, err := files.Open(ctx, "/workspace/work/blob.bin", vfs.OpenMode{Write: true})
	require.NoError(t, err)

	tail := make([]byte, 2)
	tailN, tailErr := bigFile.ReadAt(ctx, tail, vfs.MaxReadFileBytes-1)
	_, writeErr := bin.WriteAt([]byte("x"), 0)
	truncateErr := bin.Truncate(3)
	closeErr := bin.Close(ctx)

	require.Equal(t, int64(4), latin1.Size)
	require.Equal(t, int64(vfs.MaxReadFileBytes+1), big.Size)
	require.Equal(t, int64(vfs.MaxReadFileBytes+1), bigFile.Size())
	require.NoError(t, tailErr)
	require.Equal(t, 2, tailN)
	require.ErrorIs(t, bigFile.Truncate(1), vfs.ErrReadOnly)
	_, err = bigFile.WriteAt([]byte("x"), 0)
	require.ErrorIs(t, err, vfs.ErrReadOnly)
	require.NoError(t, bigFile.Close(ctx))
	require.NoError(t, writeErr)
	require.NoError(t, truncateErr)
	require.NoError(t, closeErr)
	data, err := ms.Route(ctx, "/workspace/work/blob.bin").ReadFile(ctx)
	require.NoError(t, err)
	require.Equal(t, "x\x00b", string(data))
}

func TestFiles_makesMovesListsAndRemovesEntries(t *testing.T) {
	ms, files := filesSession(t)
	ctx := t.Context()

	require.NoError(t, files.Mkdir(ctx, "/workspace/work/a/b"))
	require.NoError(t, files.Rename(ctx, "/workspace/work/note.txt", "/workspace/work/a/b/note.txt"))
	entries, err := files.ReadDir(ctx, "/workspace/work/a/b")
	require.NoError(t, err)
	require.NoError(t, files.Remove(ctx, "/workspace/work/blob.bin"))

	require.Equal(t, []string{"note.txt"}, []string{entries[0].Name})
	moved, err := ms.Route(ctx, "/workspace/work/a/b/note.txt").ReadFile(ctx)
	require.NoError(t, err)
	require.Equal(t, "hello\n", string(moved))
	_, err = files.Stat(ctx, "/workspace/work/blob.bin")
	require.ErrorIs(t, err, vfs.ErrNotExist)
}

// Each case is one refusal of Files or OpenFile.
func TestFiles_refusesWhatTheViewCannotDo(t *testing.T) {
	_, files := filesSession(t)
	ctx := t.Context()
	open := func(p string, mode vfs.OpenMode) error {
		_, err := files.Open(ctx, p, mode)
		return err
	}
	cases := []struct {
		name string
		err  error
		want error
	}{
		{"a new entry beside the workspace", files.Mkdir(ctx, "/x"), vfs.ErrNotMounted},
		{"removing a root entry", files.Remove(ctx, "/workspace"), vfs.ErrPermission},
		{"a move of the workspace", files.Rename(ctx, "/workspace", "/workspace/work/x"), vfs.ErrPermission},
		{"a move out of a read-only mount", files.Rename(ctx, "/workspace/ro/x.txt", "/workspace/work/x.txt"), vfs.ErrReadOnly},
		{"a move of a missing file", files.Rename(ctx, "/workspace/work/none", "/workspace/work/x"), vfs.ErrNotExist},
		{"a move into a read-only mount", files.Rename(ctx, "/workspace/work/note.txt", "/workspace/ro/note.txt"), vfs.ErrReadOnly},
		{"a move of a document", files.Rename(ctx, "/workspace/work/Spec.docx", "/workspace/work/Old.docx"), vfs.ErrReadOnly},
		{"a move to a document's name", files.Rename(ctx, "/workspace/work/note.txt", "/workspace/work/note.docx"), vfs.ErrReadOnly},
		{"a file created beside the mounts", open("/x.txt", vfs.OpenMode{Create: true}), vfs.ErrNotMounted},
		{"a new document", open("/workspace/work/new.docx", vfs.OpenMode{Create: true}), vfs.ErrReadOnly},
		{"a file created in a read-only mount", open("/workspace/ro/x.txt", vfs.OpenMode{Create: true}), vfs.ErrReadOnly},
		{"a file opened to write in a read-only mount", open("/workspace/ro/x.txt", vfs.OpenMode{Write: true}), vfs.ErrReadOnly},
		{"a missing file", open("/workspace/work/none", vfs.OpenMode{}), vfs.ErrNotExist},
		{"a directory", open("/workspace/work", vfs.OpenMode{}), vfs.ErrIsDir},
		{"a write to a document", open("/workspace/work/Spec.docx", vfs.OpenMode{Write: true}), vfs.ErrReadOnly},
		{"a document that does not decode", open("/workspace/work/broken.docx", vfs.OpenMode{}), nil},
		{"the stat of a document that does not decode", func() error { _, err := files.Stat(ctx, "/workspace/work/broken.docx"); return err }(), nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.want == nil {
				require.Error(t, c.err)
				return
			}
			require.ErrorIs(t, c.err, c.want)
		})
	}
}

func TestFiles_refusesAFileLargerThanTheLimit(t *testing.T) {
	_, files := filesSession(t)
	ctx := t.Context()
	note, err := files.Open(ctx, "/workspace/work/note.txt", vfs.OpenMode{Write: true})
	require.NoError(t, err)

	_, writeErr := note.WriteAt([]byte("x"), vfs.MaxReadFileBytes)
	truncateErr := note.Truncate(vfs.MaxReadFileBytes + 1)
	renameErr := files.Rename(ctx, "/workspace/work/big.bin", "/workspace/work/moved.bin")
	_, openErr := files.Open(ctx, "/workspace/work/big.txt", vfs.OpenMode{Write: true})

	require.ErrorIs(t, writeErr, vfs.ErrTooLarge)
	require.ErrorIs(t, truncateErr, vfs.ErrTooLarge)
	require.ErrorIs(t, renameErr, vfs.ErrTooLarge)
	require.ErrorIs(t, openErr, vfs.ErrTooLarge)
	require.NoError(t, note.Close(ctx))
}

func TestFiles_reportsAChangeItCannotWriteBack(t *testing.T) {
	_, files := filesSession(t)
	ctx := t.Context()
	note, err := files.Open(ctx, "/workspace/work/gone.txt", vfs.OpenMode{Create: true})
	require.NoError(t, err)
	_, err = note.WriteAt([]byte("x"), 0)
	require.NoError(t, err)
	require.NoError(t, files.Remove(ctx, "/workspace/work/gone.txt"))
	require.NoError(t, files.Mkdir(ctx, "/workspace/work/gone.txt"))

	err = note.Close(ctx)

	require.Error(t, err)
}
