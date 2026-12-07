// Package azureblob connects the vfs Blob provider to the Azure Blob SDK:
//
//	vfs.Blob(azureblob.API{Client: client}, container)
package azureblob

import (
	"context"
	"errors"
	"io"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"

	"github.com/ryanaldo34/tacklr/vfs"
)

// API is a vfs.S3API over the Azure Blob SDK (Azure Blob Storage and
// Azurite).
type API struct {
	// Client is required.
	Client *azblob.Client
}

// Head implements vfs.S3API.
func (a API) Head(ctx context.Context, bucket, key string) (vfs.S3Object, error) {
	props, err := a.Client.ServiceClient().NewContainerClient(bucket).NewBlobClient(key).GetProperties(ctx, nil)
	if err != nil {
		return vfs.S3Object{}, mapBlobError(err)
	}
	obj := vfs.S3Object{
		Size:        deref(props.ContentLength),
		ModTime:     deref(props.LastModified),
		ContentType: deref(props.ContentType),
	}
	if props.ETag != nil {
		obj.ETag = string(*props.ETag)
	}
	return obj, nil
}

// Get implements vfs.S3API.
func (a API) Get(ctx context.Context, bucket, key string, off, n int64) (io.ReadCloser, error) {
	out, err := a.Client.DownloadStream(ctx, bucket, key, &azblob.DownloadStreamOptions{
		Range: azblob.HTTPRange{Offset: off, Count: n},
	})
	if err != nil {
		return nil, mapBlobError(err)
	}
	return out.Body, nil
}

// Put implements vfs.S3API.
func (a API) Put(ctx context.Context, bucket, key string, body []byte) error {
	_, err := a.Client.UploadBuffer(ctx, bucket, key, body, nil)
	return mapBlobError(err)
}

// Delete implements vfs.S3API.
func (a API) Delete(ctx context.Context, bucket, key string) error {
	_, err := a.Client.DeleteBlob(ctx, bucket, key, nil)
	return mapBlobError(err)
}

// List implements vfs.S3API with delimiter "/" for virtual directories.
func (a API) List(ctx context.Context, bucket, prefix string, limit int32) (keys []string, dirs []string, err error) {
	opts := &container.ListBlobsHierarchyOptions{}
	if prefix != "" {
		opts.Prefix = &prefix
	}
	if limit > 0 {
		opts.MaxResults = &limit
	}
	pager := a.Client.ServiceClient().NewContainerClient(bucket).NewListBlobsHierarchyPager("/", opts)
	for pager.More() && (limit == 0 || len(keys)+len(dirs) < int(limit)) {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, nil, mapBlobError(err)
		}
		if page.Segment == nil {
			continue
		}
		for _, obj := range page.Segment.BlobItems {
			if obj != nil && obj.Name != nil {
				keys = append(keys, *obj.Name)
			}
		}
		for _, p := range page.Segment.BlobPrefixes {
			if p != nil && p.Name != nil {
				dirs = append(dirs, *p.Name)
			}
		}
	}
	return keys, dirs, nil
}

func deref[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}

// mapBlobError is the vfs.StatusErr of the HTTP reply err carries, or err.
func mapBlobError(err error) error {
	if re, ok := errors.AsType[*azcore.ResponseError](err); ok {
		return vfs.StatusErr(re.StatusCode, err)
	}
	return err
}
