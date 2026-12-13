// Package awsauth is the AWS credentials of the process's environment,
// without the AWS SDK: from the standard sources a container has, in
// order, the environment, a web identity token (EKS IRSA), the container
// credentials endpoint (ECS, EKS Pod Identity), then the instance
// metadata service (IMDSv2).
package awsauth

import (
	"cmp"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// Credentials are AWS credentials: temporary ones have a Token and expire.
type Credentials struct {
	ID      string    `json:"AccessKeyId"`
	Secret  string    `json:"SecretAccessKey"`
	Token   string    `json:"Token"`
	Expires time.Time `json:"Expiration"`
}

// Chain is the credentials of the process's environment, from the first
// standard source it configures, kept until five minutes before they
// expire.
type Chain struct {
	hc     *http.Client
	region string

	mu  sync.Mutex
	got Credentials
}

// New is the Chain of the environment over hc (nil: http.DefaultClient),
// whose web identity is exchanged at the STS of region.
func New(hc *http.Client, region string) *Chain {
	return &Chain{hc: cmp.Or(hc, http.DefaultClient), region: region}
}

// refreshBefore is how long before temporary credentials expire they are
// fetched again.
const refreshBefore = 5 * time.Minute

// Get is the credentials to sign with. It fails naming the source that
// failed, or when no source is configured.
func (c *Chain) Get(ctx context.Context) (Credentials, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.got.ID != "" && (c.got.Expires.IsZero() || time.Until(c.got.Expires) > refreshBefore) {
		return c.got, nil
	}
	got, err := c.fetch(ctx)
	if err != nil {
		return Credentials{}, err
	}
	c.got = got
	return got, nil
}

// fetch reads the credentials of the first source the environment
// configures: its keys, a web identity token for a role, the container
// credentials endpoint, else the instance metadata service.
func (c *Chain) fetch(ctx context.Context) (Credentials, error) {
	if id := os.Getenv("AWS_ACCESS_KEY_ID"); id != "" {
		return Credentials{ID: id, Secret: os.Getenv("AWS_SECRET_ACCESS_KEY"), Token: os.Getenv("AWS_SESSION_TOKEN")}, nil
	}
	if file := os.Getenv("AWS_WEB_IDENTITY_TOKEN_FILE"); file != "" {
		return c.webIdentity(ctx, file)
	}
	if full, rel := os.Getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI"), os.Getenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"); full != "" || rel != "" {
		return c.container(ctx, cmp.Or(full, "http://169.254.170.2"+rel))
	}
	return c.instance(ctx, cmp.Or(os.Getenv("AWS_EC2_METADATA_SERVICE_ENDPOINT"), "http://169.254.169.254"))
}

// webIdentity assumes the role AWS_ROLE_ARN with the web identity token
// in file, at STS (AWS_ENDPOINT_URL_STS, else the region's).
func (c *Chain) webIdentity(ctx context.Context, file string) (Credentials, error) {
	token, err := os.ReadFile(file) //nolint:gosec // G703: the token file the environment names
	if err != nil {
		return Credentials{}, fmt.Errorf("aws: web identity token: %w", err)
	}
	form := url.Values{
		"Action": {"AssumeRoleWithWebIdentity"}, "Version": {"2011-06-15"},
		"RoleArn": {os.Getenv("AWS_ROLE_ARN")}, "RoleSessionName": {cmp.Or(os.Getenv("AWS_ROLE_SESSION_NAME"), "tacklr")},
		"WebIdentityToken": {strings.TrimSpace(string(token))},
	}
	endpoint := cmp.Or(os.Getenv("AWS_ENDPOINT_URL_STS"), "https://sts."+c.region+".amazonaws.com")
	body, err := c.fetchBody(ctx, http.MethodPost, endpoint+"/", map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, form.Encode())
	if err != nil {
		return Credentials{}, fmt.Errorf("aws: web identity: %w", err)
	}
	var out struct {
		Creds struct {
			ID      string    `xml:"AccessKeyId"`
			Secret  string    `xml:"SecretAccessKey"`
			Token   string    `xml:"SessionToken"`
			Expires time.Time `xml:"Expiration"`
		} `xml:"AssumeRoleWithWebIdentityResult>Credentials"`
	}
	if err := xml.Unmarshal(body, &out); err != nil { //nolint:gosec // G709: STS's answer decodes into a typed struct
		return Credentials{}, fmt.Errorf("aws: web identity: %w", err)
	}
	return Credentials(out.Creds), nil
}

// container reads the credentials of the container credentials endpoint
// at uri, authorized by AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE's token,
// else AWS_CONTAINER_AUTHORIZATION_TOKEN.
func (c *Chain) container(ctx context.Context, uri string) (Credentials, error) {
	token := os.Getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN")
	if file := os.Getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"); file != "" {
		raw, err := os.ReadFile(file) //nolint:gosec // G703: the token file the environment names
		if err != nil {
			return Credentials{}, fmt.Errorf("aws: container credentials token: %w", err)
		}
		token = strings.TrimSpace(string(raw))
	}
	var headers map[string]string
	if token != "" {
		headers = map[string]string{"Authorization": token}
	}
	return c.fetchJSON(ctx, "container credentials", uri, headers)
}

// instance reads the credentials of the instance's role from the
// instance metadata service at base, with an IMDSv2 session token.
func (c *Chain) instance(ctx context.Context, base string) (Credentials, error) {
	token, err := c.fetchBody(ctx, http.MethodPut, base+"/latest/api/token", map[string]string{"X-aws-ec2-metadata-token-ttl-seconds": "21600"}, "")
	if err != nil {
		return Credentials{}, fmt.Errorf("aws: no credentials in the environment, and the instance metadata service: %w", err)
	}
	headers := map[string]string{"X-aws-ec2-metadata-token": string(token)}
	roles := base + "/latest/meta-data/iam/security-credentials/"
	role, err := c.fetchBody(ctx, http.MethodGet, roles, headers, "")
	if err != nil {
		return Credentials{}, fmt.Errorf("aws: instance role: %w", err)
	}
	name, _, _ := strings.Cut(strings.TrimSpace(string(role)), "\n")
	return c.fetchJSON(ctx, "instance credentials", roles+name, headers)
}

// fetchJSON gets the JSON credentials at uri with headers; what names the
// source in its error.
func (c *Chain) fetchJSON(ctx context.Context, what, uri string, headers map[string]string) (Credentials, error) {
	body, err := c.fetchBody(ctx, http.MethodGet, uri, headers, "")
	var out Credentials
	if err == nil {
		err = json.Unmarshal(body, &out)
	}
	if err == nil && out.ID == "" {
		err = errors.New("no AccessKeyId")
	}
	if err != nil {
		return Credentials{}, fmt.Errorf("aws: %s: %w", what, err)
	}
	return out, nil
}

// fetchBody is the body of a method request to uri with headers and body.
// It fails for an answer that is not 200.
func (c *Chain) fetchBody(ctx context.Context, method, uri string, headers map[string]string, body string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, uri, strings.NewReader(body)) //nolint:gosec // G704: the credential endpoints the environment names
	if err != nil {
		return nil, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := c.hc.Do(req) //nolint:gosec // G704: the credential endpoints the environment names
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("%s %s: %s", method, resp.Status, out)
	}
	return out, err
}
