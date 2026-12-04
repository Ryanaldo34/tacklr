package vfs_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/vfs/mount"

	"github.com/ryanaldo34/tacklr/internal/testdrive"
	"github.com/ryanaldo34/tacklr/internal/testhttp"
	"github.com/ryanaldo34/tacklr/vfs"
)

// mountDrive mounts folder root-a of api at /workspace/contracts with a
// user binding.
func mountDrive(t *testing.T, api *testdrive.FX, writable bool) *vfs.MountSession {
	t.Helper()
	return mountDriveWith(t, testdrive.Open(t, api, nil), mount.Binding{
		Provider: "gdrive", Writable: writable,
		Params: map[string]string{mount.ParamFolderID: "root-a"},
		Auth:   mount.Credential{Token: "t"},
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
	if b.Params == nil {
		b.Params = map[string]string{}
	}
	b.Params[mount.ParamName] = "contracts"
	return vfs.Tree(vfs.At("contracts", open))(t.Context(), "s", vfs.Request{Bindings: []mount.Binding{b}})
}

// TestDrive_aFolderIDMustNameAFolderThatResolves: a binding mounts My
// Drive with no folder ID, and does not mount a folder ID that names a
// file, nothing, or a shortcut to a file that is gone. A shortcut to itself
// and a path below a file are not found.
func TestDrive_aFolderIDMustNameAFolderThatResolves(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fx := testdrive.Tree()
	fx.Add("", vfs.DriveMeta{ID: "root", Name: "My Drive", MimeType: "application/vnd.google-apps.folder"}, nil)
	fx.Add("root-a", vfs.DriveMeta{ID: "dangle", Name: "dangle", MimeType: "application/vnd.google-apps.shortcut", TargetID: "gone"}, nil)
	fx.Add("root-a", vfs.DriveMeta{ID: "loop", Name: "loop", MimeType: "application/vnd.google-apps.shortcut", TargetID: "loop"}, nil)
	open := testdrive.Open(t, fx, nil)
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

// TestDrive_aDriveAPIWithNoFindResolvesByListing: a host DriveAPI that
// embeds the Google client has no Find, so a path resolves by listing
// whole folders.
func TestDrive_aDriveAPIWithNoFindResolvesByListing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	srv := testhttp.New(t, testdrive.Tree())
	noFind := struct{ vfs.DriveAPI }{vfs.NewGoogleDrive(vfs.NewTokenHolder(mount.Credential{Token: "t"}), srv.URL+"/", srv.Client())}
	ms := mountDriveWith(t, vfs.Drive(noFind), mount.Binding{Params: map[string]string{mount.ParamFolderID: "root-a"}})

	got, err := ms.Route(ctx, "/workspace/contracts/acme/note.md").ReadFile(ctx)

	if err != nil || string(got) != "# hi\n\n" {
		t.Fatalf("read = %q %v", got, err)
	}
}

// export sets the HTML export of the Drive file id.
func export(t *testing.T, fx *testdrive.FX, id string, data []byte) {
	t.Helper()
	fx.Edit(t, id, func(n *testdrive.Node) { n.Export = data })
}

// TestDrive_aGoogleDocOrSheetReadsFromItsAPIOnAWritableMountElseItsExport:
// a writable mount reads a Google Doc or Sheet from the Docs or Sheets API,
// and a read-only one from its HTML export. The shell sees it as its text.
func TestDrive_aGoogleDocOrSheetReadsFromItsAPIOnAWritableMountElseItsExport(t *testing.T) {
	t.Parallel()
	budget, err := os.ReadFile("testdata/drive_export_budget.zip")
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		writable bool
		file, id string
		node     testdrive.Node
		want     string
	}{
		"a Doc from the Docs API":     {true, "Spec", "doc1", testdrive.Node{API: []byte(`{"body": {"content": [{"paragraph": {"elements": [{"textRun": {"content": "from the API\n"}}]}}]}}`)}, "from the API"},
		"a Doc from its export":       {false, "Spec", "doc1", testdrive.Node{Export: []byte("<p>exported</p>")}, "exported"},
		"a Sheet from the Sheets API": {true, "Budget", "sheet1", testdrive.Node{API: []byte(`{"sheets": [{"properties": {"sheetId": 1, "title": "Budget"}, "data": [{"rowData": [{"values": [{"formattedValue": "43", "userEnteredValue": {"formulaValue": "A1+1"}}]}]}]}]}`)}, "=A1+1"},
		"a Sheet from its export":     {false, "Budget", "sheet1", testdrive.Node{Export: budget}, "42"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			fx := testdrive.Tree()
			fx.Edit(t, c.id, func(n *testdrive.Node) { n.API, n.Export = c.node.API, c.node.Export })
			ms := mountDrive(t, fx, c.writable)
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
// Drive reports unchanged reads the export it kept, and a Doc Drive
// reports modified reads its new export.
func TestDrive_aGoogleFileReadsWhatItKeptUntilDriveReportsAChange(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fx := testdrive.Tree()
	export(t, fx, "doc1", []byte("<p>v1</p>"))
	ms := mountDrive(t, fx, false)
	read := func() string {
		doc, err := ms.Route(ctx, "/workspace/contracts/Spec").ReadText(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return doc.(vfs.Structured).Blocks()[0].Text
	}
	first := read()
	export(t, fx, "doc1", []byte("<p>v2</p>"))

	kept := read()
	fx.Edit(t, "doc1", func(n *testdrive.Node) { n.Meta.ModTime = n.Meta.ModTime.Add(time.Second) })
	changed := read()

	if first != "v1" || kept != "v1" || changed != "v2" {
		t.Fatalf("reads = %q, %q, %q, want v1, the kept v1, then v2", first, kept, changed)
	}
}

// TestDrive_aFailedDriveCallEndsTheOperation: a Drive, Docs or Sheets call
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
		"a refused export":            {false, refused("files.export", "sheet1"), "Budget", routeOps["text"], vfs.ErrPermission},
		"a refused Docs read":         {true, refused("documents.get", "doc1"), "Spec", routeOps["text"], vfs.ErrPermission},
		"a refused trash":             {true, refused("files.update", "nda"), "nda.pdf", routeOps["remove"], vfs.ErrPermission},
		"a refused upload":            {true, refused("files.update", "nda"), "nda.pdf", write, vfs.ErrPermission},
		"a refused root of a write":   {true, refused("files.get", "root-a"), "nda.pdf", write, vfs.ErrPermission},
		"a refused parent of a write": {true, testdrive.Fault{Call: "files.get", ID: "root-a", Skip: 1, Status: http.StatusForbidden}, "new.txt", write, vfs.ErrPermission},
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
