package tlsfiles_test

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/tlsfiles"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
)

// TestAListenerTakesRotatedFilesAtTheNextHandshake: once a Kubernetes
// secret of the certificate and the client CA bundle swaps to a new
// version, the next handshake serves the new certificate and verifies
// clients with the new bundle; a version whose certificate does not load
// leaves the last good material in place.
func TestAListenerTakesRotatedFilesAtTheNextHandshake(t *testing.T) {
	first, second := tlstest.NewAuthority(t), tlstest.NewAuthority(t)
	s := tlstest.MountSecret(t, first)
	pair, err := tlsfiles.Pair(s.Cert, s.Key)
	require.NoError(t, err)
	pool, err := tlsfiles.Pool(s.CA)
	require.NoError(t, err)
	config := tlsfiles.Listener(pair, pool)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	handshake := func(a *tlstest.Authority) error {
		served := make(chan error, 1)
		go func() {
			conn, err := ln.Accept()
			if err == nil {
				defer conn.Close()
				err = tls.Server(conn, config).HandshakeContext(t.Context())
			}
			served <- err
		}()
		conn, err := tls.Dial("tcp", ln.Addr().String(), tlstest.ClientConfig(t, a, a))
		if err == nil {
			defer conn.Close()
		}
		return errors.Join(err, <-served)
	}
	cert, key := second.ServerPEM(t)

	before := handshake(first)
	s.Update(t, second.PEM(), cert, key)
	rotated := handshake(second)
	s.Update(t, second.PEM(), "not PEM", key)
	kept := handshake(second)

	require.NoError(t, before)
	require.NoError(t, rotated)
	require.NoError(t, kept)
}

func TestFilesThatDoNotLoadSayWhy(t *testing.T) {
	s := tlstest.MountSecret(t, tlstest.NewAuthority(t))
	empty := filepath.Join(t.TempDir(), "empty.pem")
	require.NoError(t, os.WriteFile(empty, nil, 0o600))

	_, poolErr := tlsfiles.Pool(empty)
	_, missingErr := tlsfiles.Pool(filepath.Join(t.TempDir(), "missing.pem"))
	_, pairErr := tlsfiles.Pair(s.Cert, s.CA)

	require.EqualError(t, poolErr, "the file holds no PEM certificate")
	require.ErrorIs(t, missingErr, os.ErrNotExist)
	require.ErrorContains(t, pairErr, "tls:")
}

func TestAdmitAdmitsACertificateThatCarriesAnID(t *testing.T) {
	cert, err := x509.ParseCertificate(tlstest.ClientConfig(t, tlstest.NewAuthority(t), tlstest.NewAuthority(t)).Certificates[0].Certificate[0])
	require.NoError(t, err)

	admitted := tlsfiles.Admit([]string{"engine.test", "spiffe://tacklr.test/runtime"})(cert)
	refused := tlsfiles.Admit([]string{"engine.test"})(cert)

	require.NoError(t, admitted)
	require.EqualError(t, refused, `the client certificate's SANs ["spiffe://tacklr.test/runtime"] are none of the admitted ["engine.test"]`)
}

func TestAServerAndAClientOfFilesShakeHands(t *testing.T) {
	ca := tlstest.NewAuthority(t)
	s := tlstest.MountSecret(t, ca)
	dir := t.TempDir()
	cert, key := ca.ClientPEM(t)
	certPath, keyPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certPath, []byte(cert), 0o600))
	require.NoError(t, os.WriteFile(keyPath, []byte(key), 0o600))
	serverPair, err := tlsfiles.Pair(s.Cert, s.Key)
	require.NoError(t, err)
	clientPair, err := tlsfiles.Pair(certPath, keyPath)
	require.NoError(t, err)
	pool, err := tlsfiles.Pool(s.CA)
	require.NoError(t, err)
	server, client := net.Pipe()
	served := make(chan error, 1)
	go func() { served <- tls.Server(server, tlsfiles.Server(serverPair, pool)).HandshakeContext(t.Context()) }()
	config := tlsfiles.Client(clientPair, pool)
	config.ServerName = "127.0.0.1"

	err = tls.Client(client, config).HandshakeContext(t.Context())

	require.NoError(t, err)
	require.NoError(t, <-served)
}
