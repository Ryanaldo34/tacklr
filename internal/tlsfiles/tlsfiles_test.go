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

// shake is the outcome of a TLS handshake, over loopback TCP, of a client
// of client with a server of server: the client's error, and the
// server's.
func shake(t *testing.T, server, client *tls.Config) (clientErr, serverErr error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	served := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err == nil {
			defer conn.Close()
			err = tls.Server(conn, server).HandshakeContext(t.Context())
		}
		served <- err
	}()
	conn, err := tls.Dial("tcp", ln.Addr().String(), client)
	if err == nil {
		_ = conn.Close()
	}
	return err, <-served
}

// TestAClientTakesRotatedRootsAtTheNextHandshake: once the CA bundle a
// client verifies servers with rotates, its next handshake verifies with
// the new bundle, whole certificate chains included; a server its roots do
// not verify, or a client that names no server, is refused.
func TestAClientTakesRotatedRootsAtTheNextHandshake(t *testing.T) {
	first, second := tlstest.NewAuthority(t), tlstest.NewAuthority(t)
	s := tlstest.MountSecret(t, first)
	cert, key := first.ClientPEM(t)
	s.Update(t, first.PEM(), cert, key)
	pair, err := tlsfiles.Pair(s.Cert, s.Key)
	require.NoError(t, err)
	roots, err := tlsfiles.Pool(s.CA)
	require.NoError(t, err)
	config := tlsfiles.Client(pair, roots, "127.0.0.1")
	chained := second.ServerConfig(t)
	chained.Certificates[0].Certificate = append(chained.Certificates[0].Certificate, second.Cert().Raw)
	mutual := first.ServerConfig(t)
	mutual.ClientAuth = tls.RequireAndVerifyClientCert

	before, _ := shake(t, mutual, config)
	s.Update(t, second.PEM(), cert, key)
	rotated, _ := shake(t, chained, config)
	stranger, _ := shake(t, first.ServerConfig(t), config)
	nameless, _ := shake(t, chained, tlsfiles.Client(pair, roots, ""))

	require.NoError(t, before)
	require.NoError(t, rotated)
	require.ErrorContains(t, stranger, "certificate signed by unknown authority")
	require.ErrorContains(t, nameless, "the client names no server to verify")
}

// TestStrictRequiresAVerifiedClientCertificate: a strict server takes a
// client only with a certificate its client CAs verify, whatever the
// config its GetConfigForClient gives.
func TestStrictRequiresAVerifiedClientCertificate(t *testing.T) {
	ca := tlstest.NewAuthority(t)
	lax := ca.ServerConfig(t)
	server := tlsfiles.Strict(&tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return lax, nil }})
	anonymous := tlstest.ClientConfig(t, ca, ca)
	anonymous.Certificates = nil

	_, with := shake(t, server, tlstest.ClientConfig(t, ca, ca))
	_, without := shake(t, server, anonymous)

	require.NoError(t, with)
	require.ErrorContains(t, without, "client didn't provide a certificate")
}
