package awsauth_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/engine/internal/awsauth"
)

// sources are the environment variables that pick a source of
// credentials.
var sources = []string{"AWS_ACCESS_KEY_ID", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ENDPOINT_URL_STS", "AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "AWS_CONTAINER_AUTHORIZATION_TOKEN", "AWS_EC2_METADATA_SERVICE_ENDPOINT"}

// environment sets the sources of env for the test, and unsets the
// others.
func environment(t *testing.T, env map[string]string) {
	t.Helper()
	for _, k := range sources {
		t.Setenv(k, env[k])
	}
	for k, v := range env {
		t.Setenv(k, v)
	}
}

// TestChain_getsTheFirstSourceTheEnvironmentConfigures: the environment's
// keys are taken as they are, a web identity token is exchanged at STS
// for the role, the container endpoint is read with its token, and with
// none the instance metadata service gives its role's; temporary
// credentials are kept until shortly before they expire.
func TestChain_getsTheFirstSourceTheEnvironmentConfigures(t *testing.T) {
	// Arrange
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("jwt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	later := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	soon := time.Now().Add(time.Minute).UTC().Format(time.RFC3339)
	var mu sync.Mutex
	var seen []string
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.Path+" "+r.Header.Get("Authorization")+r.Header.Get("X-aws-ec2-metadata-token")+string(body))
		mu.Unlock()
		switch r.URL.Path {
		case "/sts/":
			fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>WEB</AccessKeyId><SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken><Expiration>%s</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`, later)
		case "/ecs":
			fmt.Fprintf(w, `{"AccessKeyId":"ECS","SecretAccessKey":"s","Token":"t","Expiration":%q}`, soon)
		case "/latest/api/token":
			_, _ = io.WriteString(w, "imds-token")
		case "/latest/meta-data/iam/security-credentials/":
			_, _ = io.WriteString(w, "role\n")
		case "/latest/meta-data/iam/security-credentials/role":
			fmt.Fprintf(w, `{"Code":"Success","AccessKeyId":"EC2","SecretAccessKey":"s","Token":"t","Expiration":%q}`, later)
		}
	}))
	t.Cleanup(src.Close)
	t.Setenv("AWS_ROLE_ARN", "arn:role")
	var got []string
	get := func(env map[string]string, times int) {
		environment(t, env)
		chain := awsauth.New(nil, "us-east-1")
		for range times {
			c, err := chain.Get(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, c.ID+"/"+c.Secret+"/"+c.Token)
		}
	}

	// Act
	get(map[string]string{"AWS_ACCESS_KEY_ID": "KEY", "AWS_SECRET_ACCESS_KEY": "s", "AWS_SESSION_TOKEN": "t"}, 1)
	get(map[string]string{"AWS_WEB_IDENTITY_TOKEN_FILE": token, "AWS_ENDPOINT_URL_STS": src.URL + "/sts"}, 2)
	get(map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": src.URL + "/ecs", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": token}, 2)
	get(map[string]string{"AWS_EC2_METADATA_SERVICE_ENDPOINT": src.URL}, 1)

	// Assert
	if want := []string{"KEY/s/t", "WEB/s/t", "WEB/s/t", "ECS/s/t", "ECS/s/t", "EC2/s/t"}; !slices.Equal(got, want) {
		t.Fatalf("got %v; want the keys, the web identity's twice, the container's twice and the instance's", got)
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{
		"POST /sts/ Action=AssumeRoleWithWebIdentity&RoleArn=arn%3Arole&RoleSessionName=tacklr&Version=2011-06-15&WebIdentityToken=jwt",
		"GET /ecs jwt", "GET /ecs jwt",
		"PUT /latest/api/token ", "GET /latest/meta-data/iam/security-credentials/ imds-token", "GET /latest/meta-data/iam/security-credentials/role imds-token",
	}
	if !slices.Equal(seen, want) {
		t.Fatalf("the sources saw %q; want %q", seen, want)
	}
}

// TestChain_aSourceThatFailsFailsNamingIt: a token file that is not
// there, a source that answers an error or no keys, and no source at all
// each fail naming the source.
func TestChain_aSourceThatFailsFailsNamingIt(t *testing.T) {
	// Arrange
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nokeys", "/latest/api/token":
			_, _ = io.WriteString(w, "{}")
		case "/garbled/":
			_, _ = io.WriteString(w, "<")
		default:
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	t.Cleanup(src.Close)
	hangsUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		c, _, _ := w.(http.Hijacker).Hijack()
		_ = c.Close()
	}))
	t.Cleanup(hangsUp.Close)
	missing := filepath.Join(t.TempDir(), "missing")
	cases := []struct {
		want string
		env  map[string]string
	}{
		{"web identity token", map[string]string{"AWS_WEB_IDENTITY_TOKEN_FILE": missing}},
		{"web identity: POST 403", map[string]string{"AWS_WEB_IDENTITY_TOKEN_FILE": "/dev/null", "AWS_ENDPOINT_URL_STS": src.URL}},
		{"web identity: XML", map[string]string{"AWS_WEB_IDENTITY_TOKEN_FILE": "/dev/null", "AWS_ENDPOINT_URL_STS": src.URL + "/garbled"}},
		{"container credentials token", map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": src.URL, "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": missing}},
		{"container credentials: no AccessKeyId", map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": src.URL + "/nokeys", "AWS_CONTAINER_AUTHORIZATION_TOKEN": "t"}},
		{"container credentials: GET 403", map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": src.URL + "/forbidden"}},
		{"container credentials: parse", map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": "http://bad host"}},
		{"instance role: GET 403", map[string]string{"AWS_EC2_METADATA_SERVICE_ENDPOINT": src.URL}},
		{"the instance metadata service", map[string]string{"AWS_EC2_METADATA_SERVICE_ENDPOINT": hangsUp.URL}},
	}

	for _, tc := range cases {
		environment(t, tc.env)

		// Act
		_, err := awsauth.New(nil, "us-east-1").Get(t.Context())

		// Assert
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v; want an error naming it", tc.want, err)
		}
	}
}
