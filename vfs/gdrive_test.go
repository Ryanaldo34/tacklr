package vfs_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/credstest"
	"github.com/ryanaldo34/tacklr/internal/drivetest"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// mountDrive mounts folder root-a of api at /workspace/contracts with a
// user binding.
func mountDrive(t *testing.T, api *drivetest.FX, writable bool) *vfs.MountSession {
	t.Helper()
	return mountDriveWith(t, drivetest.Open(t, api), mount.Binding{
		Provider: mount.ProviderGoogleDrive, Writable: writable,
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
	b.Params[mount.ParamName] = "contracts"
	return vfs.Tree(vfs.At("contracts", open))(t.Context(), "s", vfs.Request{
		Bindings:    []mount.Binding{b},
		Credentials: credstest.New(credential.Credential{Name: "contracts", Token: "tok"}),
	})
}

// TestDrive_aFolderIDMustNameAFolderThatResolves: a binding mounts My
// Drive with no folder ID, and does not mount a folder ID that names a
// file or a shortcut to a file that is gone, nor a binding of another
// provider. A shortcut to itself and a path below a file are not found.
func TestDrive_aFolderIDMustNameAFolderThatResolves(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fx := drivetest.Tree()
	fx.Add("", drivetest.File{ID: "root", Name: "My Drive", MimeType: "application/vnd.google-apps.folder"}, nil)
	fx.Add("root-a", drivetest.File{ID: "dangle", Name: "dangle", MimeType: "application/vnd.google-apps.shortcut", ShortcutDetails: &drivetest.ShortcutDetails{TargetID: "gone"}}, nil)
	fx.Add("root-a", drivetest.File{ID: "loop", Name: "loop", MimeType: "application/vnd.google-apps.shortcut", ShortcutDetails: &drivetest.ShortcutDetails{TargetID: "loop"}}, nil)
	open := drivetest.Open(t, fx)
	at := func(folderID string) error {
		_, err := mountDriveErr(t, open, mount.Binding{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamFolderID: folderID}})
		return err
	}
	ms := mountDrive(t, fx, false)

	_, foreign := mountDriveErr(t, open, mount.Binding{Provider: mount.ProviderMicrosoft, Params: map[string]string{}})
	myDrive := at("")
	file, dangling := at("nda"), at("dangle")
	_, loopErr := ms.Route(ctx, "/workspace/contracts/loop").Stat(ctx)
	_, belowErr := ms.Route(ctx, "/workspace/contracts/nda.pdf/x").Stat(ctx)

	if myDrive != nil {
		t.Errorf("mount of My Drive = %v", myDrive)
	}
	if !errors.Is(file, vfs.ErrNotDir) || foreign == nil {
		t.Errorf("mount of a file = %v, with a Graph binding = %v, want both refused", file, foreign)
	}
	for name, err := range map[string]error{"a shortcut to a gone file": dangling, "a shortcut to itself": loopErr, "a path below a file": belowErr} {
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
	ms := mountDrive(t, drivetest.Tree(), true)

	_, readErr := ms.Route(ctx, "/workspace/contracts/dup.txt").ReadFile(ctx)
	removeErr := ms.Route(ctx, "/workspace/contracts/dup.txt").Remove(ctx)

	if !errors.Is(readErr, vfs.ErrAmbiguous) || !errors.Is(removeErr, vfs.ErrAmbiguous) {
		t.Fatalf("read = %v, remove = %v, want ErrAmbiguous", readErr, removeErr)
	}
}

// docsText is the HTML of testdata/docs_get_tabs.json: a section for each
// tab and child tab (one with no title is named by its id), headings,
// marks, a nested ordered list then a bulleted one, images and a table.
const docsText = `<html><body>
<section><h1 class="tab">Intro</h1>
<h1>Intro</h1>
<h6>Deep</h6>
<p>Low</p>
<p>See <strong>x</strong> <s><em>i</em></s> and <a href="mailto:maya">Maya</a></p>
<ol>
<ol>
<li>a</li>
</ol>
</ol>
<ul>
<li>b</li>
</ul>
<img alt="Chart" src="https://img">
<p>Fig</p>
<img alt="" src="">
<table><tr><td>Cell</td><td></td></tr></table>
</section>
<section><h1 class="tab">t.c</h1>
<p>Untitled</p>
</section>
<section><h1 class="tab">Appendix</h1>
<p>More</p>
</section>
</body></html>`

// sheetsText is the text of testdata/sheets_get.json: a formula as it was
// entered, every other cell as it shows.
const sheetsText = "# Sheet: Budget\nDate\tAmount\tTRUE\t3.5\t42\tshown\n2026-01-01\t$42.00\tclip\toverflow\t\t\n=A1+1\tFALSE\t#N/A\tplain\t\t\n# Sheet: Empty"

// TestDrive_aGoogleDocOrSheetReadsFromItsAPI: a Google Doc reads from the
// Docs API as the HTML of every tab, and a Sheet from the Sheets API as
// the text of its sheets. The shell sees the size of that text.
func TestDrive_aGoogleDocOrSheetReadsFromItsAPI(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		file, id, api, want string
	}{
		"a Doc":   {"Spec", "doc1", "testdata/docs_get_tabs.json", docsText},
		"a Sheet": {"Budget", "sheet1", "testdata/sheets_get.json", sheetsText},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			api, err := os.ReadFile(c.api)
			if err != nil {
				t.Fatal(err)
			}
			fx := drivetest.Tree()
			fx.Edit(t, c.id, func(n *drivetest.Node) { n.API = api })
			ms := mountDrive(t, fx, false)
			p := "/workspace/contracts/" + c.file

			text, err := ms.Route(ctx, p).ReadText(ctx)
			st, statErr := vfs.NewFiles(ms).Stat(ctx, p)

			if err != nil || text != c.want {
				t.Fatalf("read text = %v\n%s\nwant\n%s", err, text, c.want)
			}
			if statErr != nil || st.Size != int64(len(text)) {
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
	ms := mountDrive(t, drivetest.Tree(), true)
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

// TestDrive_aDocumentDecodesOnceForEachVersion: the shell's stat of a
// Doc reads the Docs API once while Drive reports the same version, and
// again when the version changes.
func TestDrive_aDocumentDecodesOnceForEachVersion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fx := drivetest.Tree()
	fx.Edit(t, "doc1", func(n *drivetest.Node) { n.API = []byte(`{}`) })
	files := vfs.NewFiles(mountDrive(t, fx, false))
	first, firstErr := files.Stat(ctx, "/workspace/contracts/Spec")
	fx.Fail(drivetest.Fault{Call: "documents.get", Status: http.StatusForbidden})

	kept, keptErr := files.Stat(ctx, "/workspace/contracts/Spec")
	fx.Edit(t, "doc1", func(n *drivetest.Node) { n.Meta.Version++ })
	_, changedErr := files.Stat(ctx, "/workspace/contracts/Spec")

	if firstErr != nil || keptErr != nil || kept.Size != first.Size {
		t.Fatalf("stats = %+v %v, then %+v %v, want the same size", first, firstErr, kept, keptErr)
	}
	if !errors.Is(changedErr, vfs.ErrPermission) {
		t.Fatalf("stat of a new version = %v, want the refused Docs read", changedErr)
	}
}

// TestDrive_aFailedDriveCallEndsTheOperation: a Drive call that the
// server refuses ends the read or write that made it with the error of
// the call.
func TestDrive_aFailedDriveCallEndsTheOperation(t *testing.T) {
	t.Parallel()
	refused := func(call, id string) drivetest.Fault {
		return drivetest.Fault{Call: call, ID: id, Status: http.StatusForbidden}
	}
	write := func(ctx context.Context, r vfs.Route) error { return r.WriteFile(ctx, []byte("x")) }
	for name, c := range map[string]struct {
		writable bool
		fault    drivetest.Fault
		path     string
		op       func(context.Context, vfs.Route) error
	}{
		"a refused listing":                {false, refused("files.list", "root-a"), "", routeOps["list"]},
		"a refused upload":                 {true, refused("files.update", "nda"), "nda.pdf", write},
		"a refused lookup of a new folder": {true, refused("files.list", "root-a"), "dir", routeOps["mkdir"]},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			fx := drivetest.Tree()
			ms := mountDrive(t, fx, c.writable)
			fx.Fail(c.fault)

			err := c.op(ctx, ms.Route(ctx, "/workspace/contracts/"+c.path))

			if !errors.Is(err, vfs.ErrPermission) {
				t.Fatalf("err = %v, want ErrPermission", err)
			}
		})
	}
}

// TestDrive_contract: a Google Drive folder meets the backend contract.
func TestDrive_contract(t *testing.T) {
	t.Parallel()
	runContract(t, func(t *testing.T) contractBackend {
		return contractBackend{Session: mountDrive(t, drivetest.Tree(), true), Root: "/workspace/contracts"}
	})
}
