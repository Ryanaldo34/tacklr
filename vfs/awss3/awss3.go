// Package awss3 connects the vfs S3 provider to the AWS SDK v2 S3 client:
//
//	vfs.S3(awss3.API{Client: client}, bucket)
package awss3

import (
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/internal/httprange"
)

// API is a vfs.S3API over the AWS SDK v2 client (AWS S3, MinIO, and the S3
// endpoint of R2).
type API struct {
	// Client is required.
	Client *s3.Client
}

// Head implements vfs.S3API.
func (a API) Head(ctx context.Context, bucket, key string) (vfs.S3Object, error) {
	out, err := a.Client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return vfs.S3Object{}, mapS3Error(err)
	}
	return vfs.S3Object{
		Size:        aws.ToInt64(out.ContentLength),
		ModTime:     aws.ToTime(out.LastModified),
		ContentType: aws.ToString(out.ContentType),
		ETag:        aws.ToString(out.ETag),
	}, nil
}

// Get implements vfs.S3API.
func (a API) Get(ctx context.Context, bucket, key string, off, n int64) (io.ReadCloser, error) {
	out, err := a.Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Range:  aws.String(httprange.Header(off, n)),
	})
	if err != nil {
		return nil, mapS3Error(err)
	}
	return out.Body, nil
}

// Put implements vfs.S3API.
func (a API) Put(ctx context.Context, bucket, key string, body []byte) error {
	_, err := a.Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(bucket),
		Key:           aws.String(key),
		Body:          bytes.NewReader(body),
		ContentLength: aws.Int64(int64(len(body))),
	})
	return mapS3Error(err)
}

// Delete implements vfs.S3API.
func (a API) Delete(ctx context.Context, bucket, key string) error {
	_, err := a.Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	return mapS3Error(err)
}

// List implements vfs.S3API with delimiter "/" for virtual directories.
func (a API) List(ctx context.Context, bucket, prefix string, limit int32) (keys []string, dirs []string, err error) {
	in := &s3.ListObjectsV2Input{
		Bucket:    aws.String(bucket),
		Prefix:    aws.String(prefix),
		Delimiter: aws.String("/"),
	}
	if limit > 0 {
		in.MaxKeys = &limit
	}
	pager := s3.NewListObjectsV2Paginator(a.Client, in)
	for pager.HasMorePages() && (limit == 0 || len(keys)+len(dirs) < int(limit)) {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, nil, mapS3Error(err)
		}
		for _, obj := range page.Contents {
			if obj.Key != nil {
				keys = append(keys, *obj.Key)
			}
		}
		for _, p := range page.CommonPrefixes {
			if p.Prefix != nil {
				dirs = append(dirs, *p.Prefix)
			}
		}
	}
	return keys, dirs, nil
}

// mapS3Error is the vfs.StatusErr of the HTTP reply err carries, or err.
func mapS3Error(err error) error {
	if re, ok := errors.AsType[interface {
		error
		HTTPStatusCode() int
	}](err); ok {
		return vfs.StatusErr(re.HTTPStatusCode(), err)
	}
	return err
}
