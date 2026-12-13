// Package tlstest is a test certificate authority, for tests of mTLS
// links: it issues server certificates for 127.0.0.1 and client
// certificates, and mounts them as a Kubernetes secret does (Secret).
package tlstest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Authority is a test certificate authority.
type Authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	// Pool holds the authority's certificate.
	Pool *x509.CertPool
}

// NewAuthority is a new authority, valid for an hour.
func NewAuthority(t *testing.T) *Authority {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "tacklr test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &Authority{cert: cert, key: key, Pool: pool}
}

func (a *Authority) issue(t *testing.T, template *x509.Certificate) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template.SerialNumber = big.NewInt(time.Now().UnixNano())
	template.NotBefore = time.Now().Add(-time.Hour)
	template.NotAfter = time.Now().Add(time.Hour)
	template.KeyUsage = x509.KeyUsageDigitalSignature
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// ServerConfig is a server TLS config for 127.0.0.1 that trusts
// clients of a.
func (a *Authority) ServerConfig(t *testing.T) *tls.Config {
	t.Helper()
	return a.server(t, &x509.Certificate{IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}})
}

// NamedServerConfig is ServerConfig for the server name name alone.
func (a *Authority) NamedServerConfig(t *testing.T, name string) *tls.Config {
	t.Helper()
	return a.server(t, &x509.Certificate{DNSNames: []string{name}})
}

func (a *Authority) server(t *testing.T, template *x509.Certificate) *tls.Config {
	t.Helper()
	template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	return &tls.Config{Certificates: []tls.Certificate{a.issue(t, template)}, ClientCAs: a.Pool, MinVersion: tls.VersionTLS13}
}

// ClientConfig is a client TLS config that trusts servers of trust and has
// a client certificate from issuer.
func ClientConfig(t *testing.T, trust, issuer *Authority) *tls.Config {
	t.Helper()
	return NamedClientConfig(t, trust, issuer, "")
}

// NamedClientConfig is ClientConfig with a client certificate whose
// subject's common name is name. The certificate is valid for 127.0.0.1
// too, as a test server's own client certificate is.
func NamedClientConfig(t *testing.T, trust, issuer *Authority, name string) *tls.Config {
	t.Helper()
	certificate := issuer.issue(t, &x509.Certificate{
		Subject:     pkix.Name{CommonName: name},
		URIs:        []*url.URL{{Scheme: "spiffe", Host: "tacklr.test", Path: "/runtime"}},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	return &tls.Config{Certificates: []tls.Certificate{certificate}, RootCAs: trust.Pool, MinVersion: tls.VersionTLS13}
}

// Cert is a's certificate.
func (a *Authority) Cert() *x509.Certificate {
	return a.cert
}

// PEM is a's certificate in PEM.
func (a *Authority) PEM() string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.cert.Raw}))
}

// ClientPEM is a client certificate from a and its key, in PEM.
func (a *Authority) ClientPEM(t *testing.T) (cert, key string) {
	t.Helper()
	return encode(t, ClientConfig(t, a, a).Certificates[0])
}

// ServerPEM is a server certificate for 127.0.0.1 from a and its key, in
// PEM.
func (a *Authority) ServerPEM(t *testing.T) (cert, key string) {
	t.Helper()
	return encode(t, a.ServerConfig(t).Certificates[0])
}

func encode(t *testing.T, certificate tls.Certificate) (cert, key string) {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(certificate.PrivateKey)
	require.NoError(t, err)
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Certificate[0]})),
		string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
}

// Secret is a CA bundle, a certificate and its key in the volume of a
// Kubernetes secret: each file links to its namesake in ..data, a link to
// the directory of the secret's current version.
type Secret struct {
	Dir, CA, Cert, Key string
}

// MountSecret mounts a secret of a's CA and a server certificate of a in
// a directory of the test's.
func MountSecret(t *testing.T, a *Authority) Secret {
	t.Helper()
	dir := t.TempDir()
	s := Secret{Dir: dir, CA: filepath.Join(dir, "ca.pem"), Cert: filepath.Join(dir, "cert.pem"), Key: filepath.Join(dir, "key.pem")}
	for _, path := range []string{s.CA, s.Cert, s.Key} {
		require.NoError(t, os.Symlink(filepath.Join("..data", filepath.Base(path)), path))
	}
	cert, key := a.ServerPEM(t)
	s.Update(t, a.PEM(), cert, key)
	return s
}

// Update writes a version of the secret of ca, cert and key, and swaps
// ..data to it, as the kubelet does.
func (s Secret) Update(t *testing.T, ca, cert, key string) {
	t.Helper()
	version, err := os.MkdirTemp(s.Dir, "..version")
	require.NoError(t, err)
	for name, content := range map[string]string{"ca.pem": ca, "cert.pem": cert, "key.pem": key} {
		require.NoError(t, os.WriteFile(filepath.Join(version, name), []byte(content), 0o600))
	}
	next := filepath.Join(s.Dir, "..data_tmp")
	require.NoError(t, os.Symlink(filepath.Base(version), next))
	require.NoError(t, os.Rename(next, filepath.Join(s.Dir, "..data")))
}
