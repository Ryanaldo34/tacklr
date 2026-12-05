package vfs_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/vfs/mount"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/azuritetest"
	"github.com/ryanaldo34/tacklr/internal/s3test"
	"github.com/ryanaldo34/tacklr/internal/testdrive"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/awss3"
	"github.com/ryanaldo34/tacklr/vfs/azureblob"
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
		return vfstest.Backend{Session: ms, Root: "/workspace/data", ReadsAfterRemove: true}
	})
}

// TestS3_contract: an S3 bucket meets the backend contract.
func TestS3_contract(t *testing.T) {
	t.Parallel()
	client, bucket := s3test.Start(t)
	vfstest.Run(t, func(t *testing.T) vfstest.Backend {
		return prefixedBackend(t, vfs.S3(awss3.API{Client: client}, bucket))
	})
}

// TestBlob_contract: an Azure Blob container meets the backend contract.
func TestBlob_contract(t *testing.T) {
	t.Parallel()
	client, container := azuritetest.Start(t)
	vfstest.Run(t, func(t *testing.T) vfstest.Backend {
		return prefixedBackend(t, vfs.Blob(azureblob.API{Client: client}, container))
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

// prefixedBackend mounts open under a key prefix no other case uses.
func prefixedBackend(t *testing.T, open vfs.Open) vfstest.Backend {
	t.Helper()
	ms, err := vfs.Tree(vfs.At("data", open))(t.Context(), "sess-contract", vfs.Request{
		Bindings: []mount.Binding{{Writable: true, Params: map[string]string{mount.ParamName: "data", "prefix": uuid.NewString()}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return vfstest.Backend{Session: ms, Root: "/workspace/data"}
}
