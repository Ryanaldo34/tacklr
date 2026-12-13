package main

import (
	"bytes"
	"crypto/tls"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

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

func TestSandboxOf_isTheSupervisorAndTheGatewayTheEnvironmentNames(t *testing.T) {
	t.Parallel()
	s := tlstest.MountSecret(t, tlstest.NewAuthority(t))
	env := map[string]string{"SANDBOX_SUPERVISOR": "supervisor:9444", "SANDBOX_GATEWAY": "gateway:9443", "SANDBOX_CA": s.CA, "SANDBOX_CERT": s.Cert, "SANDBOX_KEY": s.Key}
	ca, err := os.ReadFile(s.CA)
	require.NoError(t, err)

	sandbox, err := sandboxOf(func(name string) string { return env[name] })
	none, noneErr := sandboxOf(func(string) string { return "" })
	_, missingErr := sandboxOf(func(name string) string { return map[string]string{"SANDBOX_SUPERVISOR": "s:1"}[name] })

	require.NoError(t, err)
	require.Equal(t, "supervisor:9444", sandbox.Supervisor.Address)
	require.Equal(t, "gateway:9443", sandbox.Gateway.Address)
	require.Equal(t, string(ca), sandbox.Gateway.CA)
	require.NoError(t, noneErr)
	require.Nil(t, none)
	require.ErrorContains(t, missingErr, "SANDBOX_CA: open")
}
