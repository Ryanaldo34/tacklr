package vfs_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/internal/testdrive"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/internal/vfstest"
)

// Every built-in backend runs the same contract. A backend that shares one
// server across cases gives each case its own prefix, so cases never see
// each other's files and nothing is reset between them.

// TestLocal_contract: a local directory meets the backend contract.
func TestLocal_contract(t *testing.T) {
	t.Parallel()
	vfstest.Run(t, func(t *testing.T) vfstest.Backend {
		ms, err := vfs.Tree(vfs.At("data", vfs.Local(t.TempDir())))(t.Context(), "sess-local", vfs.Request{})
		if err != nil {
			t.Fatal(err)
		}
		return vfstest.Backend{Session: ms, Root: "/workspace/data"}
	})
}

// TestDrive_contract: a Google Drive folder meets the backend contract.
func TestDrive_contract(t *testing.T) {
	t.Parallel()
	vfstest.Run(t, func(t *testing.T) vfstest.Backend {
		return vfstest.Backend{Session: mountDrive(t, testdrive.Tree(), true), Root: "/workspace/contracts"}
	})
}

// TestGraph_contract: a Microsoft Graph drive meets the backend contract.
func TestGraph_contract(t *testing.T) {
	t.Parallel()
	vfstest.Run(t, func(t *testing.T) vfstest.Backend {
		_, srv := startGraph(t)
		ms := mountGraphHTTP(t, srv, true)
		return vfstest.Backend{Session: ms, Root: "/workspace/legal"}
	})
}
