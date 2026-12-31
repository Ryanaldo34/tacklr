package main

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/engine/sandbox/gateway"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/vfs"
)

// azurite is a connection string of Azurite's well-known account.
const azurite = "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://azurite:10000/devstoreaccount1;"

// environment is the environment of every required variable, with the
// files of s, and extra.
func environment(s tlstest.Secret, extra map[string]string) func(string) string {
	env := map[string]string{
		"TACKLR_GATEWAY_TLS_CERT":   s.Cert,
		"TACKLR_GATEWAY_TLS_KEY":    s.Key,
		"TACKLR_GATEWAY_CLIENT_CA":  s.CA,
		"TACKLR_GATEWAY_ENGINE_IDS": "spiffe://tacklr.test/runtime",
	}
	maps.Copy(env, extra)
	return func(name string) string { return env[name] }
}

func TestParseConfig_everyMountKindIsAMountOfTheGateway(t *testing.T) {
	s := tlstest.MountSecret(t, tlstest.NewAuthority(t))
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.txt"), []byte("a"), 0o600))
	mounts := `[{"name":"scratch","kind":"local","dir":"` + dir + `"},` +
		`{"name":"data","kind":"s3","bucket":"b","prefix":"p","endpoint":"http://minio:9000","read_only":true},` +
		`{"name":"blobs","kind":"azureblob","container":"c","connection_string_env":"BLOBS"}]`

	c, err := parseConfig(environment(s, map[string]string{"TACKLR_GATEWAY_MOUNTS": mounts, "AWS_REGION": "us-east-1", "BLOBS": azurite}))

	require.NoError(t, err)
	require.Equal(t, ":9443", c.addr)
	_, err = gateway.New(c.gateway)
	require.NoError(t, err)
	names := map[string]bool{}
	for _, m := range c.gateway.Mounts {
		names[m.Name] = m.ReadOnly
		_, openErr := m.Open(t.Context(), vfs.Slot{Name: m.Name})
		require.NoError(t, openErr)
	}
	require.Equal(t, map[string]bool{"scratch": false, "data": true, "blobs": false}, names)
	scratch, err := c.gateway.Mounts[0].Open(t.Context(), vfs.Slot{})
	require.NoError(t, err)
	st, err := scratch.Stat(t.Context(), "a.txt")
	require.NoError(t, err)
	require.Equal(t, int64(1), st.Size)
}

func TestParseConfig_oneErrorNamesEveryVariableThatIsMissingOrNotValid(t *testing.T) {
	s := tlstest.MountSecret(t, tlstest.NewAuthority(t))
	cases := []struct {
		name string
		env  func(string) string
		want []string
	}{
		{"an empty environment names every required variable", func(string) string { return "" }, []string{
			"TACKLR_GATEWAY_TLS_CERT is required", "TACKLR_GATEWAY_TLS_KEY is required", "TACKLR_GATEWAY_CLIENT_CA is required", "TACKLR_GATEWAY_ENGINE_IDS is required",
		}},
		{"mounts that are not JSON", environment(s, map[string]string{"TACKLR_GATEWAY_MOUNTS": "scratch"}), []string{
			"TACKLR_GATEWAY_MOUNTS is not a JSON array of mounts",
		}},
		{"mounts that are not valid name each one and why", environment(s, map[string]string{"BAD": "nope", "TACKLR_GATEWAY_MOUNTS": `[` +
			`{"name":"a/b","kind":"local","dir":"/x"},{"name":"x","kind":"local"},{"name":"x","kind":"local","dir":"/x"},` +
			`{"name":"s","kind":"s3"},{"name":"z","kind":"azureblob","container":"c"},` +
			`{"name":"y","kind":"azureblob","container":"c","connection_string_env":"BAD"},{"name":"g","kind":"git"}]`}), []string{
			`mount 0: its name "a/b" is not one path segment`,
			"mount 1: a local mount needs its dir",
			`mount 2: its name "x" is another mount's`,
			"mount 3: an s3 mount needs its bucket, and a region or AWS_REGION",
			"mount 4: an azureblob mount needs its container, and connection_string_env naming a variable that is set",
			"mount 5: the connection string in BAD:",
			`mount 6: its kind "git" is local, s3 or azureblob`,
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := parseConfig(c.env)

			require.Error(t, err)
			require.Len(t, strings.Split(err.Error(), "\n"), len(c.want), err.Error())
			for _, want := range c.want {
				require.ErrorContains(t, err, want)
			}
		})
	}
}

func TestParseConfig_anS3MountSignsWithTheEnvironmentsCredentials(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDTEST")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	signed := make(chan string, 1)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case signed <- r.Header.Get("Authorization"):
		default:
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(api.Close)
	mounts := `[{"name":"data","kind":"s3","bucket":"b","region":"us-east-1","endpoint":"` + api.URL + `"}]`
	c, err := parseConfig(environment(tlstest.MountSecret(t, tlstest.NewAuthority(t)), map[string]string{"TACKLR_GATEWAY_MOUNTS": mounts}))
	require.NoError(t, err)
	data, err := c.gateway.Mounts[0].Open(t.Context(), vfs.Slot{})
	require.NoError(t, err)

	_, err = data.Stat(t.Context(), "a.txt")

	require.ErrorIs(t, err, vfs.ErrNotExist)
	require.Contains(t, <-signed, "Credential=AKIDTEST/")
}
