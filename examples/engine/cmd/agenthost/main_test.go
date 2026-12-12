package main

import (
	"bytes"
	"crypto/tls"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/tlstest"
)

// TestLinkOf_eachHandshakeTakesTheCurrentClientCertificate: a client
// certificate rotated in its files after the agent host started is the
// one its next handshake presents.
func TestLinkOf_eachHandshakeTakesTheCurrentClientCertificate(t *testing.T) {
	t.Parallel()
	// Arrange
	ca := tlstest.NewAuthority(t)
	dir := t.TempDir()
	env := map[string]string{"ENGINE_CA": filepath.Join(dir, "ca.pem"), "AGENT_HOST_CERT": filepath.Join(dir, "cert.pem"), "AGENT_HOST_KEY": filepath.Join(dir, "key.pem")}
	write := func(cert, key string) {
		for path, content := range map[string]string{env["ENGINE_CA"]: ca.PEM(), env["AGENT_HOST_CERT"]: cert, env["AGENT_HOST_KEY"]: key} {
			if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	write(ca.ClientPEM(t))
	link, err := linkOf(func(name string) string { return env[name] })
	if err != nil {
		t.Fatal(err)
	}
	rotated, key := ca.ClientPEM(t)
	write(rotated, key)

	// Act
	got, err := link.TLS.GetClientCertificate(&tls.CertificateRequestInfo{})

	// Assert
	block, _ := pem.Decode([]byte(rotated))
	if err != nil || len(got.Certificate) != 1 || !bytes.Equal(got.Certificate[0], block.Bytes) {
		t.Fatalf("presented %v %v; want the rotated certificate", got, err)
	}
}
