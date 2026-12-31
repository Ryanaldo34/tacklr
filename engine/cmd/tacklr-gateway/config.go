package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/ryanaldo34/tacklr/engine/internal/awsauth"
	"github.com/ryanaldo34/tacklr/engine/internal/envconfig"
	"github.com/ryanaldo34/tacklr/engine/internal/tlsfiles"
	"github.com/ryanaldo34/tacklr/engine/sandbox/gateway"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/awss3"
	"github.com/ryanaldo34/tacklr/vfs/azureblob"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// config is the gateway's configuration: its listener, and the gateway
// it serves there.
type config struct {
	addr    string
	gateway gateway.Config
}

// mountConfig is one of the gateway's own mounts in TACKLR_GATEWAY_MOUNTS:
// a local directory (Dir), an S3 bucket (Bucket, in Region or AWS_REGION,
// at Endpoint or AWS's) or an Azure Blob container (Container, of the
// connection string in the variable ConnectionStringEnv), under Prefix.
type mountConfig struct {
	Name                string `json:"name"`
	Kind                string `json:"kind"`
	ReadOnly            bool   `json:"read_only"`
	Dir                 string `json:"dir"`
	Bucket              string `json:"bucket"`
	Container           string `json:"container"`
	Prefix              string `json:"prefix"`
	Endpoint            string `json:"endpoint"`
	Region              string `json:"region"`
	ConnectionStringEnv string `json:"connection_string_env"`
}

// parseConfig is the configuration in the environment getenv reads. It
// fails with one error that names every variable that is missing or not
// valid.
func parseConfig(getenv func(string) string) (config, error) {
	env := &envconfig.Env{Getenv: getenv}
	env.Required("TACKLR_GATEWAY_TLS_CERT")
	env.Required("TACKLR_GATEWAY_TLS_KEY")
	env.Required("TACKLR_GATEWAY_CLIENT_CA")
	server, clients := env.Pair("TACKLR_GATEWAY_TLS_CERT", "TACKLR_GATEWAY_TLS_KEY"), env.Pool("TACKLR_GATEWAY_CLIENT_CA")
	c := config{
		addr: cmp.Or(getenv("TACKLR_GATEWAY_ADDR"), ":9443"),
		gateway: gateway.Config{
			Engines: tlsfiles.Admit(env.List("TACKLR_GATEWAY_ENGINE_IDS")),
			Kinds:   map[string]vfs.Open{mount.ProviderGoogleDrive: vfs.Drive("", nil), mount.ProviderMicrosoft: vfs.Graph("", nil)},
		},
	}
	if server != nil && clients != nil {
		c.gateway.TLS = tlsfiles.Listener(server, clients, "h2")
	}
	var mounts []mountConfig
	if v := getenv("TACKLR_GATEWAY_MOUNTS"); v != "" {
		if err := json.Unmarshal([]byte(v), &mounts); err != nil {
			env.Errs = append(env.Errs, fmt.Errorf("TACKLR_GATEWAY_MOUNTS is not a JSON array of mounts: %w", err))
		}
	}
	var chain *awsauth.Chain
	for i, m := range mounts {
		open, err := m.open(getenv, &chain)
		if !fs.ValidPath(m.Name) || m.Name == "." || strings.Contains(m.Name, "/") {
			err = errors.Join(err, fmt.Errorf("its name %q is not one path segment", m.Name))
		}
		if slices.ContainsFunc(mounts[:i], func(o mountConfig) bool { return o.Name == m.Name }) {
			err = errors.Join(err, fmt.Errorf("its name %q is another mount's", m.Name))
		}
		if err != nil {
			env.Errs = append(env.Errs, fmt.Errorf("TACKLR_GATEWAY_MOUNTS mount %d: %w", i, err))
			continue
		}
		c.gateway.Mounts = append(c.gateway.Mounts, gateway.Mount{Name: m.Name, Open: open, ReadOnly: m.ReadOnly})
	}
	return c, env.Err()
}

// open is the Open of the mount m. Its S3 client signs with the AWS
// credentials of the environment, the chain that the first S3 mount makes.
func (m mountConfig) open(getenv func(string) string, chain **awsauth.Chain) (vfs.Open, error) {
	switch m.Kind {
	case "local":
		if m.Dir == "" {
			return nil, errors.New("a local mount needs its dir")
		}
		return vfs.Local(m.Dir), nil
	case "s3":
		region := cmp.Or(m.Region, getenv("AWS_REGION"), getenv("AWS_DEFAULT_REGION"))
		if m.Bucket == "" || region == "" {
			return nil, errors.New("an s3 mount needs its bucket, and a region or AWS_REGION")
		}
		if *chain == nil {
			*chain = awsauth.New(&http.Client{Timeout: credentialsTimeout}, region)
		}
		signer := *chain
		options := s3.Options{
			Region: region,
			Credentials: aws.CredentialsProviderFunc(func(ctx context.Context) (aws.Credentials, error) {
				c, err := signer.Get(ctx)
				return aws.Credentials{AccessKeyID: c.ID, SecretAccessKey: c.Secret, SessionToken: c.Token, CanExpire: !c.Expires.IsZero(), Expires: c.Expires}, err
			}),
		}
		if endpoint := cmp.Or(m.Endpoint, getenv("AWS_ENDPOINT_URL")); endpoint != "" {
			options.BaseEndpoint, options.UsePathStyle = aws.String(endpoint), true
		}
		return prefixed(vfs.S3(awss3.API{Client: s3.New(options)}, m.Bucket), m.Prefix), nil
	case "azureblob":
		conn := getenv(m.ConnectionStringEnv)
		if m.Container == "" || conn == "" {
			return nil, errors.New("an azureblob mount needs its container, and connection_string_env naming a variable that is set")
		}
		client, err := azblob.NewClientFromConnectionString(conn, nil)
		if err != nil {
			return nil, fmt.Errorf("the connection string in %s: %w", m.ConnectionStringEnv, err)
		}
		return prefixed(vfs.Blob(azureblob.API{Client: client}, m.Container), m.Prefix), nil
	}
	return nil, fmt.Errorf("its kind %q is local, s3 or azureblob", m.Kind)
}

// credentialsTimeout bounds each request for the AWS credentials of the
// S3 mounts, whose signer waits for them with no deadline of its own.
const credentialsTimeout = 30 * time.Second

// prefixed is open, of the bucket's objects under prefix.
func prefixed(open vfs.Open, prefix string) vfs.Open {
	return func(ctx context.Context, slot vfs.Slot) (vfs.Provider, error) {
		slot.Binding.Params = map[string]string{"prefix": prefix}
		return open(ctx, slot)
	}
}
