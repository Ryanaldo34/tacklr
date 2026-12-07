package vfs_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs/mount"

	"github.com/ryanaldo34/tacklr/vfs"
)

// TestTree_aMemberNeedsOneSegmentAndAnEmptyOneIsSkipped: a member whose
// name is not one path segment fails the tree, two members with one name
// are ambiguous, and a member whose Open returns no provider is left out
// of the tree. A binding found by its name mounts the member read-only
// unless it is writable.
func TestTree_aMemberNeedsOneSegmentAndAnEmptyOneIsSkipped(t *testing.T) {
	t.Parallel()
	skip := vfs.Open(func(context.Context, vfs.Slot) (vfs.Provider, error) { return nil, nil })

	_, twoSegments := vfs.Tree(vfs.At("a/b", vfs.Local(t.TempDir())))(t.Context(), t.Name(), vfs.Request{})
	_, twice := vfs.Tree(vfs.At("legal", vfs.Local(t.TempDir())), vfs.At("legal", vfs.Local(t.TempDir())))(t.Context(), t.Name(), vfs.Request{})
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
	if !errors.Is(writeErr, vfs.ErrReadOnly) {
		t.Fatalf("write to a member bound read-only = %v, want ErrReadOnly", writeErr)
	}
	if !errors.Is(twice, vfs.ErrAmbiguous) {
		t.Fatalf("one name twice = %v, want ErrAmbiguous", twice)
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
// fails, and when a codec is for a type the session already has.
func TestWithCodecs_failsTheOpen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	open := func(o vfs.OpenVFS) error {
		_, err := o(ctx, "s", vfs.Request{})
		return err
	}

	badTree := open(vfs.Tree(vfs.At("", nil)).WithCodecs())
	dup := open(vfs.Tree().WithCodecs(typesCodec{"text/csv"}).WithCodecs(typesCodec{"text/csv"}))

	if badTree == nil {
		t.Fatal("a tree that fails to open must fail WithCodecs")
	}
	if !errors.Is(dup, vfs.ErrAlreadyRegistered) {
		t.Fatalf("second codec of a type = %v, want ErrAlreadyRegistered", dup)
	}
}
