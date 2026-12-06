package vfs_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/vfs/mount"

	"github.com/ryanaldo34/tacklr/internal/google/drive"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/internal/testdrive"
	"github.com/ryanaldo34/tacklr/vfs"
)

// mountDrive mounts folder root-a of api at /workspace/contracts with a
// user binding.
func mountDrive(t *testing.T, api *testdrive.FX, writable bool) *vfs.MountSession {
	t.Helper()
	return mountDriveWith(t, testdrive.Open(t, api), mount.Binding{
		Provider: "gdrive", Writable: writable,
		Params: map[string]string{mount.ParamFolderID: "root-a"},
	})
}

// mountDriveWith mounts open at /workspace/contracts with the binding b.
func mountDriveWith(t *testing.T, open vfs.Open, b mount.Binding) *vfs.MountSession {
	t.Helper()
	ms, err := mountDriveErr(t, open, b)
	if err != nil {
		t.Fatal(err)
	}
	return ms
}

func mountDriveErr(t *testing.T, open vfs.Open, b mount.Binding) (*vfs.MountSession, error) {
	t.Helper()
	b.Provider = "contracts"
	return vfs.Tree(vfs.At("contracts", open))(t.Context(), "s", vfs.Request{
		Bindings:    []mount.Binding{b},
		Credentials: testcreds.New(mount.Credential{Name: "contracts", Token: "tok"}),
	})
}

// TestDrive_aFolderIDMustNameAFolderThatResolves: a binding mounts My
// Drive with no folder ID, and does not mount a folder ID that names a
// file, nothing, or a shortcut to a file that is gone. A shortcut to itself
// and a path below a file are not found.
func TestDrive_aFolderIDMustNameAFolderThatResolves(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fx := testdrive.Tree()
	fx.Add("", drive.File{ID: "root", Name: "My Drive", MimeType: "application/vnd.google-apps.folder"}, nil)
	fx.Add("root-a", drive.File{ID: "dangle", Name: "dangle", MimeType: "application/vnd.google-apps.shortcut", ShortcutDetails: &drive.ShortcutDetails{TargetID: "gone"}}, nil)
	fx.Add("root-a", drive.File{ID: "loop", Name: "loop", MimeType: "application/vnd.google-apps.shortcut", ShortcutDetails: &drive.ShortcutDetails{TargetID: "loop"}}, nil)
	open := testdrive.Open(t, fx)
	at := func(folderID string) error {
		_, err := mountDriveErr(t, open, mount.Binding{Params: map[string]string{mount.ParamFolderID: folderID}})
		return err
	}
	ms := mountDrive(t, fx, false)

	myDrive := at("")
	file, missing, dangling := at("nda"), at("missing"), at("dangle")
	_, loopErr := ms.Route(ctx, "/workspace/contracts/loop").Stat(ctx)
	_, belowErr := ms.Route(ctx, "/workspace/contracts/nda.pdf/x").Stat(ctx)

	if myDrive != nil {
		t.Errorf("mount of My Drive = %v", myDrive)
	}
	if file == nil || !strings.Contains(file.Error(), "not a folder") {
		t.Errorf("mount of a file = %v, want not a folder", file)
	}
	for name, err := range map[string]error{"a missing folder": missing, "a shortcut to a gone file": dangling, "a shortcut to itself": loopErr, "a path below a file": belowErr} {
		if !errors.Is(err, vfs.ErrNotExist) {
			t.Errorf("%s = %v, want ErrNotExist", name, err)
		}
	}
}

// TestDrive_anAmbiguousNameIsRefused: a name that two files in a folder
// share does not read or remove.
func TestDrive_anAmbiguousNameIsRefused(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ms := mountDrive(t, testdrive.Tree(), true)

	_, readErr := ms.Route(ctx, "/workspace/contracts/dup.txt").ReadFile(ctx)
	removeErr := ms.Route(ctx, "/workspace/contracts/dup.txt").Remove(ctx)

	if !errors.Is(readErr, vfs.ErrAmbiguous) || !errors.Is(removeErr, vfs.ErrAmbiguous) {
		t.Fatalf("read = %v, remove = %v, want ErrAmbiguous", readErr, removeErr)
	}
}

// TestDrive_aGoogleDocOrSheetReadsFromItsAPI: a Google Doc reads from the
// Docs API and a Sheet from the Sheets API. The shell sees it as its text.
func TestDrive_aGoogleDocOrSheetReadsFromItsAPI(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		file, id string
		api      string
		want     string
	}{
		"a Doc":   {"Spec", "doc1", `{"body": {"content": [{"paragraph": {"elements": [{"textRun": {"content": "from the API\n"}}]}}]}}`, "from the API"},
		"a Sheet": {"Budget", "sheet1", `{"sheets": [{"properties": {"sheetId": 1, "title": "Budget"}, "data": [{"rowData": [{"values": [{"formattedValue": "43", "userEnteredValue": {"formulaValue": "A1+1"}}]}]}]}]}`, "=A1+1"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			fx := testdrive.Tree()
			fx.Edit(t, c.id, func(n *testdrive.Node) { n.API = []byte(c.api) })
			ms := mountDrive(t, fx, false)
			p := "/workspace/contracts/" + c.file

			doc, err := ms.Route(ctx, p).ReadText(ctx)
			st, statErr := vfs.NewFiles(ms).Stat(ctx, p)

			if err != nil || !strings.Contains(doc.Text(), c.want) {
				t.Fatalf("read text = %v %v, want %q in it", doc, err, c.want)
			}
			if statErr != nil || st.Size != int64(len(doc.Text())) {
				t.Fatalf("shell stat = %+v %v, want the size of the text", st, statErr)
			}
		})
	}
}

// TestDrive_aGoogleFileHasItsTypeAndVersionAndTakesNoBytes: a Google Doc
// stats with its Google media type, its Drive version and no size, refuses
// raw bytes and trashes. Slides has no codec.
func TestDrive_aGoogleFileHasItsTypeAndVersionAndTakesNoBytes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ms := mountDrive(t, testdrive.Tree(), true)
	spec := ms.Route(ctx, "/workspace/contracts/Spec")

	st, statErr := spec.Stat(ctx)
	writeErr := spec.WriteFile(ctx, []byte("x"))
	_, slidesErr := ms.Route(ctx, "/workspace/contracts/Deck").ReadText(ctx)
	removeErr := spec.Remove(ctx)
	_, goneErr := spec.Stat(ctx)

	if statErr != nil || st.MediaType != "application/vnd.google-apps.document" || st.Version != "1" || st.Size != 0 {
		t.Errorf("stat = %+v %v", st, statErr)
	}
	if !errors.Is(writeErr, vfs.ErrNotSupported) || !errors.Is(slidesErr, vfs.ErrNoCodec) {
		t.Errorf("raw write = %v, Slides = %v, want ErrNotSupported and ErrNoCodec", writeErr, slidesErr)
	}
	if removeErr != nil || !errors.Is(goneErr, vfs.ErrNotExist) {
		t.Errorf("remove = %v, then stat = %v, want it gone", removeErr, goneErr)
	}
}

// TestDrive_aGoogleFileReadsWhatItKeptUntilDriveReportsAChange: a Doc
// Drive reports unchanged reads the document it kept, and a Doc Drive
// reports modified reads its new document.
func TestDrive_aGoogleFileReadsWhatItKeptUntilDriveReportsAChange(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fx := testdrive.Tree()
	setDoc := func(text string) {
		fx.Edit(t, "doc1", func(n *testdrive.Node) {
			n.API = []byte(`{"body": {"content": [{"paragraph": {"elements": [{"textRun": {"content": "` + text + `"}}]}}]}}`)
		})
	}
	setDoc("v1")
	ms := mountDrive(t, fx, false)
	read := func() string {
		doc, err := ms.Route(ctx, "/workspace/contracts/Spec").ReadText(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return doc.(vfs.Structured).Blocks()[0].Text
	}
	first := read()
	setDoc("v2")

	kept := read()
	fx.Edit(t, "doc1", func(n *testdrive.Node) { n.Meta.ModifiedTime = n.Meta.ModifiedTime.Add(time.Second) })
	changed := read()

	if first != "v1" || kept != "v1" || changed != "v2" {
		t.Fatalf("reads = %q, %q, %q, want v1, the kept v1, then v2", first, kept, changed)
	}
}

// TestDrive_aFailedDriveCallEndsTheOperation: a Drive or Docs call
// that the server refuses ends the read or write that made it with the
// error of the call.
func TestDrive_aFailedDriveCallEndsTheOperation(t *testing.T) {
	t.Parallel()
	refused := func(call, id string) testdrive.Fault {
		return testdrive.Fault{Call: call, ID: id, Status: http.StatusForbidden}
	}
	write := func(ctx context.Context, r vfs.Route) error { return r.WriteFile(ctx, []byte("x")) }
	for name, c := range map[string]struct {
		writable bool
		fault    testdrive.Fault
		path     string
		op       func(context.Context, vfs.Route) error
		want     error
	}{
		"a refused listing":           {false, refused("files.list", "root-a"), "", routeOps["list"], vfs.ErrPermission},
		"a refused file":              {false, refused("files.media", "note"), "acme/note.md", routeOps["text"], vfs.ErrPermission},
		"a refused Docs read":         {true, refused("documents.get", "doc1"), "Spec", routeOps["text"], vfs.ErrPermission},
		"a refused trash":             {true, refused("files.update", "nda"), "nda.pdf", routeOps["remove"], vfs.ErrPermission},
		"a refused upload":            {true, refused("files.update", "nda"), "nda.pdf", write, vfs.ErrPermission},
		"a refused lookup of a write": {true, refused("files.list", "root-a"), "new.txt", write, vfs.ErrPermission},
		"a refused folder of a write": {true, refused("files.create", ""), "dir/new.txt", write, vfs.ErrPermission},
		"a refused new folder":        {true, refused("files.create", ""), "new", routeOps["mkdir"], vfs.ErrPermission},
		"a refused lookup of a path":  {true, refused("files.list", "sub"), "acme/x", routeOps["mkdir"], vfs.ErrPermission},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			fx := testdrive.Tree()
			ms := mountDrive(t, fx, c.writable)
			fx.Fail(c.fault)

			err := c.op(ctx, ms.Route(ctx, "/workspace/contracts/"+c.path))

			if !errors.Is(err, c.want) {
				t.Fatalf("err = %v, want %v", err, c.want)
			}
		})
	}
}
