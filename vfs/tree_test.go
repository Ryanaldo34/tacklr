package vfs_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs/mount"

	"github.com/ryanaldo34/tacklr/vfs"
)

// TestTree_aMemberNeedsANameAndAnOpenAndAnEmptyOneIsSkipped: a member with
// no name, a name of more than one segment
// or no Open fails the tree, two members with one name are ambiguous, and a
// canceled context fails the tree; a member whose Open returns no provider is left out of
// the tree. A binding found by its name mounts the member read-only unless
// it is writable.
func TestTree_aMemberNeedsANameAndAnOpenAndAnEmptyOneIsSkipped(t *testing.T) {
	t.Parallel()
	skip := vfs.Open(func(context.Context, vfs.Slot) (vfs.Provider, error) { return nil, nil })
	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	_, noName := vfs.Tree(vfs.At("", vfs.Local(t.TempDir())))(t.Context(), t.Name(), vfs.Request{})
	_, twoSegments := vfs.Tree(vfs.At("a/b", vfs.Local(t.TempDir())))(t.Context(), t.Name(), vfs.Request{})
	_, noOpen := vfs.Tree(vfs.At("work", nil))(t.Context(), t.Name(), vfs.Request{})
	_, twice := vfs.Tree(vfs.At("legal", vfs.Local(t.TempDir())), vfs.At("legal", vfs.Local(t.TempDir())))(t.Context(), t.Name(), vfs.Request{})
	_, canceledErr := vfs.Tree(vfs.At("work", vfs.Local(t.TempDir())))(canceled, t.Name(), vfs.Request{})
	ms, err := vfs.Tree(vfs.At("gone", skip), vfs.At("work", vfs.Local(t.TempDir())))(t.Context(), t.Name(), vfs.Request{
		Bindings: []mount.Binding{{Params: map[string]string{mount.ParamName: "work"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	writeErr := ms.Route(t.Context(), "/workspace/work/x").WriteFile(t.Context(), nil)
	ents, readErr := ms.Route(t.Context(), mount.WorkspacePoint).ReadDir(t.Context())

	if !errors.Is(twoSegments, vfs.ErrInvalidPath) {
		t.Fatalf("a name of two segments = %v; want ErrInvalidPath", twoSegments)
	}
	if noName == nil || noOpen == nil {
		t.Fatalf("no name = %v, no open = %v; want both refused", noName, noOpen)
	}
	if !errors.Is(writeErr, vfs.ErrReadOnly) {
		t.Fatalf("write to a member bound read-only = %v, want ErrReadOnly", writeErr)
	}
	if !errors.Is(twice, vfs.ErrAmbiguous) {
		t.Fatalf("one name twice = %v, want ErrAmbiguous", twice)
	}
	if !errors.Is(canceledErr, context.Canceled) {
		t.Fatalf("canceled open = %v", canceledErr)
	}
	if readErr != nil || len(ents) != 1 || ents[0].Name != "work" {
		t.Fatalf("ReadDir = %+v err=%v, want only the member that opened", ents, readErr)
	}
}

// typesCodec is a host codec that claims the media types it lists.
type typesCodec []string

func (c typesCodec) MediaTypes() []string { return c }
func (typesCodec) Decode(context.Context, []byte) (string, error) {
	return "", errors.New("typesCodec decodes nothing")
}

// TestWithCodecs_failsTheOpen: WithCodecs fails the open when the tree
// fails, when a codec has no types or a blank one, and when a codec is for
// a type the session already has.
func TestWithCodecs_failsTheOpen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	open := func(o vfs.OpenVFS) error {
		_, err := o(ctx, "s", vfs.Request{})
		return err
	}

	badTree := open(vfs.Tree(vfs.At("", nil)).WithCodecs())
	refused := []error{open(vfs.Tree().WithCodecs(nil)), open(vfs.Tree().WithCodecs(typesCodec(nil))), open(vfs.Tree().WithCodecs(typesCodec{""}))}
	dup := open(vfs.Tree().WithCodecs(typesCodec{"text/csv"}).WithCodecs(typesCodec{"text/csv"}))

	if badTree == nil {
		t.Fatal("a tree that fails to open must fail WithCodecs")
	}
	for i, err := range refused {
		if err == nil {
			t.Errorf("codec %d registered", i)
		}
	}
	if !errors.Is(dup, vfs.ErrAlreadyRegistered) {
		t.Fatalf("second codec of a type = %v, want ErrAlreadyRegistered", dup)
	}
}
