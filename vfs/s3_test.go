package vfs_test

import (
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/awss3"
	"github.com/ryanaldo34/tacklr/vfs/azureblob"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// TestS3_opensOnlyWithABucketAndACleanPrefix: S3 does not open without
// a bucket or with a prefix that leaves it, and S3 and Blob take the
// bucket or container of the binding over the default.
func TestS3_opensOnlyWithABucketAndACleanPrefix(t *testing.T) {
	t.Parallel()
	opened := func(open vfs.Open, params map[string]string) error {
		_, err := open(t.Context(), vfs.Slot{Binding: mount.Binding{Params: params}})
		return err
	}

	noBucket := opened(vfs.S3(awss3.API{}, ""), nil)
	badPrefix := opened(vfs.S3(awss3.API{}, "b"), map[string]string{"prefix": "a/../b"})
	bucket := opened(vfs.S3(awss3.API{}, ""), map[string]string{"bucket": "b"})
	container := opened(vfs.Blob(azureblob.API{}, ""), map[string]string{"container": "c"})

	if noBucket == nil || !errors.Is(badPrefix, vfs.ErrInvalidPath) {
		t.Errorf("no bucket = %v, prefix out of it = %v, want both refused", noBucket, badPrefix)
	}
	if bucket != nil || container != nil {
		t.Errorf("binding's bucket = %v, binding's container = %v", bucket, container)
	}
}
