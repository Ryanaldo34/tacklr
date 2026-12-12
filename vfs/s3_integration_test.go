//go:build integration

package vfs_test

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/ryanaldo34/tacklr/internal/proxytest"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/awss3"
	"github.com/ryanaldo34/tacklr/vfs/azureblob"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// TestS3_failingServerFailsTheOperation: when the S3 server fails or
// answers "not found" to the request an operation sends, the operation
// returns that failure.
func TestS3_failingServerFailsTheOperation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client, bucket := startS3(t)
	putTyped(ctx, t, client, bucket, "f.txt", "some text", "text/plain")
	putTyped(ctx, t, client, bucket, "d/", "", "")
	putTyped(ctx, t, client, bucket, "d/a.txt", "a", "text/plain")
	request := func(method, key string) func(*http.Request) bool {
		return func(r *http.Request) bool {
			return r.Method == method && !r.URL.Query().Has("list-type") && strings.TrimPrefix(r.URL.Path, "/"+bucket+"/") == key
		}
	}
	list := func(r *http.Request) bool { return r.URL.Query().Has("list-type") }
	failed := proxytest.Answer(http.StatusInternalServerError, "")
	notFound := proxytest.Answer(http.StatusNotFound, "<Error><Code>NotFound</Code><Message>gone</Message></Error>")

	for _, tc := range []struct {
		name string
		rule proxytest.Rule
		path string
		op   func(context.Context, vfs.Route) error
		want error // nil: any error
	}{
		{"a document the server does not find", proxytest.Rule{Match: request(http.MethodGet, "f.txt"), Fault: notFound}, "f.txt", routeOps["text"], vfs.ErrNotExist},
		{"a listing that fails", proxytest.Rule{Match: list, Fault: failed}, "", routeOps["list"], nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			proxy, proxied := proxyS3(t)
			ms, err := vfs.Tree(vfs.At("data", vfs.S3(awss3.API{Client: proxied}, bucket))).WithCodecs(typesCodec{"text/plain"})(ctx, "s", vfs.Request{})
			if err != nil {
				t.Fatal(err)
			}
			proxy.Set(tc.rule)

			err = tc.op(ctx, ms.Route(ctx, "/workspace/data/"+tc.path))

			if err == nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("err = %v, want %v", err, cmp.Or(tc.want, errors.New("an error")))
			}
		})
	}
}

// TestS3_readsKeysAHostWroteItself: a bucket mounted without a prefix
// is a directory that lists its top-level prefixes, and a directory that holds only a
// directory does not remove.
func TestS3_readsKeysAHostWroteItself(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client, bucket := startS3(t)
	putTyped(ctx, t, client, bucket, "runs/1/outer/inner/", "", "")
	ms, err := vfs.Tree(vfs.At("all", vfs.S3(awss3.API{Client: client}, bucket)))(ctx, "s", vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}

	top, topErr := ms.Route(ctx, "/workspace/all").ReadDir(ctx)
	root, rootErr := ms.Route(ctx, "/workspace/all").Stat(ctx)
	outerErr := ms.Route(ctx, "/workspace/all/runs/1/outer").Remove(ctx)

	if topErr != nil || !slices.ContainsFunc(top, func(e vfs.DirEntry) bool { return e.Name == "runs" && e.IsDir }) {
		t.Errorf("read dir of the bucket = %+v %v, want the runs directory", top, topErr)
	}
	if rootErr != nil || !root.IsDir {
		t.Errorf("stat of the bucket = %+v %v, want a directory", root, rootErr)
	}
	if !errors.Is(outerErr, vfs.ErrNotEmpty) {
		t.Errorf("remove of a directory that holds only a directory = %v, want ErrNotEmpty", outerErr)
	}
}

// TestS3_aStoredContentTypeIsTheMediaType: the Content-Type an object
// was stored with, without its parameters, is its media type over its
// name and bytes.
func TestS3_aStoredContentTypeIsTheMediaType(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client, bucket := startS3(t)
	putTyped(ctx, t, client, bucket, "notes", "# title\n\nbody\n", "text/markdown; charset=utf-8")
	putTyped(ctx, t, client, bucket, "blob.txt", "looks like utf8 text", "image/png")
	ms, err := vfs.Tree(vfs.At("data", vfs.S3(awss3.API{Client: client}, bucket)))(ctx, "s", vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}

	md, mdErr := ms.Route(ctx, "/workspace/data/notes").Stat(ctx)
	png, pngErr := ms.Route(ctx, "/workspace/data/blob.txt").Stat(ctx)

	if mdErr != nil || md.MediaType != "text/markdown" || pngErr != nil || png.MediaType != "image/png" {
		t.Errorf("stats = %+v %v and %+v %v, want text/markdown and image/png", md, mdErr, png, pngErr)
	}
}

func putTyped(ctx context.Context, t *testing.T, client *s3.Client, bucket, key, body, contentType string) {
	t.Helper()
	_, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(bucket),
		Key:           aws.String(key),
		Body:          strings.NewReader(body),
		ContentType:   aws.String(contentType),
		ContentLength: aws.Int64(int64(len(body))),
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestS3_contract: an S3 bucket meets the backend contract.
func TestS3_contract(t *testing.T) {
	t.Parallel()
	client, bucket := startS3(t)
	runContract(t, func(t *testing.T) contractBackend {
		return prefixedBackend(t, vfs.S3(awss3.API{Client: client}, bucket))
	})
}

// TestBlob_contract: an Azure Blob container meets the backend contract.
func TestBlob_contract(t *testing.T) {
	t.Parallel()
	client, container := startAzurite(t)
	runContract(t, func(t *testing.T) contractBackend {
		return prefixedBackend(t, vfs.Blob(azureblob.API{Client: client}, container))
	})
}

// prefixedBackend mounts open under a key prefix no other case uses.
func prefixedBackend(t *testing.T, open vfs.Open) contractBackend {
	t.Helper()
	ms, err := vfs.Tree(vfs.At("data", open))(t.Context(), "sess-contract", vfs.Request{
		Bindings: []mount.Binding{{Writable: true, Params: map[string]string{mount.ParamName: "data", "prefix": uuid.NewString()}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return contractBackend{Session: ms, Root: "/workspace/data"}
}

// TestBlob_serverAnswersReachTheCaller: when Azure Blob fails a request,
// answers 404 without an error code, lists a page without a segment, or
// omits a blob's properties, the operation returns what the answer means.
func TestBlob_serverAnswersReachTheCaller(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client, container := startAzurite(t)
	if _, err := client.UploadBuffer(ctx, container, "f.txt", []byte("some text"), nil); err != nil {
		t.Fatal(err)
	}
	proxy, proxied := proxyAzurite(t)
	ms, err := vfs.Tree(vfs.At("data", vfs.Blob(azureblob.API{Client: proxied}, container)))(ctx, "s", vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}
	route := func(name string) vfs.Route { return ms.Route(ctx, "/workspace/data/"+name) }
	method := func(m string) func(*http.Request) bool {
		return func(r *http.Request) bool { return r.Method == m && r.URL.Query().Get("comp") != "list" }
	}
	list := func(r *http.Request) bool { return r.URL.Query().Get("comp") == "list" }

	proxy.Set(proxytest.Rule{Match: list, Fault: proxytest.Answer(http.StatusInternalServerError, "")})
	_, listErr := route("").ReadDir(ctx)
	proxy.Set(proxytest.Rule{Match: list, Fault: proxytest.Answer(http.StatusOK, `<?xml version="1.0" encoding="utf-8"?><EnumerationResults ContainerName="`+container+`"></EnumerationResults>`)})
	noSegment, noSegmentErr := route("").ReadDir(ctx)
	proxy.Set(proxytest.Rule{Match: method(http.MethodGet), Fault: proxytest.Answer(http.StatusNotFound, "")})
	_, uncodedErr := route("f.txt").ReadFile(ctx)
	proxy.Set(proxytest.Rule{Match: method(http.MethodHead), Fault: proxytest.Answer(http.StatusOK, "")})
	bare, bareErr := route("f.txt").Stat(ctx)

	if listErr == nil {
		t.Error("read dir whose list fails succeeded, want the server error")
	}
	if noSegmentErr != nil || len(noSegment) != 0 {
		t.Errorf("read dir of a page without a segment = %+v %v, want an empty directory", noSegment, noSegmentErr)
	}
	if !errors.Is(uncodedErr, vfs.ErrNotExist) {
		t.Errorf("read of a blob the server answers 404 without a code = %v, want ErrNotExist", uncodedErr)
	}
	if bareErr != nil || bare.Size != 0 || !bare.ModTime.IsZero() || bare.Version != "" {
		t.Errorf("stat of a blob without properties = %+v %v, want a file with zero size, time and version", bare, bareErr)
	}
}

// s3Image is an S3-compatible server. MinIO no longer publishes images.
const s3Image = "rustfs/rustfs:1.0.4"

const s3Key, s3Secret = "tacklr", "tacklr-secret"

// s3Server starts the shared server on first use, and is its base URL.
var s3Server = sync.OnceValues(func() (*url.URL, error) {
	ctx := context.Background()
	ctr, err := testcontainers.Run(ctx, s3Image,
		testcontainers.WithEnv(map[string]string{"RUSTFS_ACCESS_KEY": s3Key, "RUSTFS_SECRET_KEY": s3Secret}),
		testcontainers.WithExposedPorts("9000/tcp"),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/health").WithPort("9000/tcp")),
	)
	if err != nil {
		return nil, err
	}
	endpoint, err := ctr.PortEndpoint(ctx, "9000/tcp", "http")
	if err != nil {
		return nil, err
	}
	return url.Parse(endpoint)
})

// s3URL is the shared server's base URL. It fails t if the server
// cannot start.
func s3URL(t testing.TB) *url.URL {
	t.Helper()
	u, err := s3Server()
	if err != nil {
		t.Fatalf("S3 server: %v", err)
	}
	return u
}

// s3Client is a path-style client for the server at endpoint. A client of the
// server retries: the server answers 503 for a moment after it starts.
// A client through a proxy does not, so a fault the proxy injects reaches
// the caller once.
func s3Client(endpoint string, retryer aws.Retryer) *s3.Client {
	return s3.New(s3.Options{
		Region:       "us-east-1",
		Credentials:  credentials.NewStaticCredentialsProvider(s3Key, s3Secret, ""),
		BaseEndpoint: aws.String(endpoint),
		UsePathStyle: true,
		Retryer:      retryer,
	})
}

// startS3 returns a client of the shared server and a new bucket on it that
// no other test uses.
func startS3(t testing.TB) (*s3.Client, string) {
	t.Helper()
	c := s3Client(s3URL(t).String(), retry.NewStandard(func(o *retry.StandardOptions) { o.MaxAttempts = 10 }))
	bucket := "t-" + strings.ToLower(rand.Text())
	if _, err := c.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("create bucket %s: %v", bucket, err)
	}
	return c, bucket
}

// proxyS3 starts a fault proxy in front of the shared server and returns it
// with a client that goes through it.
func proxyS3(t testing.TB) (*proxytest.Proxy, *s3.Client) {
	t.Helper()
	p := proxytest.Start(t, s3URL(t))
	return p, s3Client(p.URL(), aws.NopRetryer{})
}

// azuriteImage is the Azurite server.
const azuriteImage = "mcr.microsoft.com/azure-storage/azurite:3.33.0"

const (
	azuriteAccount = "devstoreaccount1"
	azuriteKey     = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)

// azuriteServer starts the shared server on first use, and is its base URL.
var azuriteServer = sync.OnceValues(func() (*url.URL, error) {
	ctx := context.Background()
	ctr, err := testcontainers.Run(ctx, azuriteImage,
		testcontainers.WithCmd("azurite-blob", "--blobHost", "0.0.0.0", "--blobPort", "10000", "--skipApiVersionCheck"),
		testcontainers.WithExposedPorts("10000/tcp"),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("10000/tcp")),
	)
	if err != nil {
		return nil, err
	}
	endpoint, err := ctr.PortEndpoint(ctx, "10000/tcp", "http")
	if err != nil {
		return nil, err
	}
	return url.Parse(endpoint)
})

// azuriteURL is the shared server's base URL. It fails t if the server
// cannot start.
func azuriteURL(t testing.TB) *url.URL {
	t.Helper()
	u, err := azuriteServer()
	if err != nil {
		t.Fatalf("Azurite: %v", err)
	}
	return u
}

// azuriteClient is a client of the Azurite azuriteAccount at endpoint, the server or a
// proxy in front of it, that tries a request up to retries+1 times. A
// client through a proxy does not retry, so a fault the proxy injects
// reaches the caller once.
func azuriteClient(t testing.TB, endpoint string, retries int32) *azblob.Client {
	t.Helper()
	conn := fmt.Sprintf("DefaultEndpointsProtocol=http;AccountName=%s;AccountKey=%s;BlobEndpoint=%s/%s;",
		azuriteAccount, azuriteKey, endpoint, azuriteAccount)
	c, err := azblob.NewClientFromConnectionString(conn, &azblob.ClientOptions{
		ClientOptions: azcore.ClientOptions{Retry: policy.RetryOptions{MaxRetries: retries, RetryDelay: 100 * time.Millisecond}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// startAzurite returns a client of the shared server and a new container on it
// that no other test uses.
func startAzurite(t testing.TB) (*azblob.Client, string) {
	t.Helper()
	c := azuriteClient(t, azuriteURL(t).String(), 8)
	name := "t" + strings.ToLower(rand.Text())
	if _, err := c.CreateContainer(t.Context(), name, nil); err != nil {
		t.Fatalf("create container %s: %v", name, err)
	}
	return c, name
}

// proxyAzurite starts a fault proxy in front of the shared server and returns it
// with a client that goes through it.
func proxyAzurite(t testing.TB) (*proxytest.Proxy, *azblob.Client) {
	t.Helper()
	p := proxytest.Start(t, azuriteURL(t))
	return p, azuriteClient(t, p.URL(), -1)
}
