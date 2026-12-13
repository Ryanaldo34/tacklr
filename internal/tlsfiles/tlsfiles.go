// Package tlsfiles is TLS material read from PEM files, which it reads
// again once they change, so a rotated certificate or CA bundle, such as
// a Kubernetes secret's next version, takes effect at the next handshake
// with no restart; and the clients a listener admits by their
// certificates' SANs (Admit).
package tlsfiles

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
)

// Files is what parse made of the PEM files at paths, which Current makes
// again once any of them changed: its path resolves to another file, as a
// rename over it or the swap of a Kubernetes secret's ..data link does, or
// the file's size or modification time changed. Checking at each use,
// rather than on a timer, takes rotated files at the next handshake with
// no goroutine to stop, for a few stat calls a handshake.
type Files[T any] struct {
	paths []string
	parse func(raw [][]byte) (T, error)

	mu    sync.Mutex
	seen  []os.FileInfo
	value T
}

// Pool is the CA bundle in the PEM file at path. It fails when the file
// cannot be read or holds no PEM certificate.
func Pool(path string) (*Files[*x509.CertPool], error) {
	return load(func(raw [][]byte) (*x509.CertPool, error) {
		p := x509.NewCertPool()
		if !p.AppendCertsFromPEM(raw[0]) {
			return nil, errors.New("the file holds no PEM certificate")
		}
		return p, nil
	}, path)
}

// Pair is the certificate and its key in the PEM files at certPath and
// keyPath. It fails when a file cannot be read or they are no key pair.
func Pair(certPath, keyPath string) (*Files[*tls.Certificate], error) {
	return load(func(raw [][]byte) (*tls.Certificate, error) {
		cert, err := tls.X509KeyPair(raw[0], raw[1])
		return &cert, err
	}, certPath, keyPath)
}

// load is the Files of paths, parsed by parse. It fails when a file
// cannot be read or parse fails.
func load[T any](parse func(raw [][]byte) (T, error), paths ...string) (*Files[T], error) {
	raw, seen, err := read(paths)
	if err != nil {
		return nil, err
	}
	value, err := parse(raw)
	if err != nil {
		return nil, err
	}
	return &Files[T]{paths: paths, parse: parse, seen: seen, value: value}, nil
}

// Current is what parse makes of the files now. Files that changed but do
// not read or parse, such as half-written ones, leave the last good value
// in place with a warning, and are read again once they change again.
func (f *Files[T]) Current(ctx context.Context) T {
	f.mu.Lock()
	defer f.mu.Unlock()
	if slices.EqualFunc(f.paths, f.seen, func(path string, seen os.FileInfo) bool {
		now, err := os.Stat(path)
		return err == nil && os.SameFile(now, seen) && now.Size() == seen.Size() && now.ModTime().Equal(seen.ModTime())
	}) {
		return f.value
	}
	raw, seen, err := read(f.paths)
	var value T
	if err == nil {
		f.seen = seen
		value, err = f.parse(raw)
	}
	if err != nil {
		slog.WarnContext(ctx, "the process keeps its last good TLS material: the files changed but do not load", "files", f.paths, "error", err)
		return f.value
	}
	f.value = value
	return value
}

// Listener is the TLS of a listener that serves server's certificate over
// TLS 1.3, with the ALPN protocols protos, to clients whose certificate
// clientCAs verifies. Each handshake takes the files' current material.
func Listener(server *Files[*tls.Certificate], clientCAs *Files[*x509.CertPool], protos ...string) *tls.Config {
	return &tls.Config{
		ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13, NextProtos: protos,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			return &tls.Config{
				Certificates: []tls.Certificate{*server.Current(hello.Context())}, ClientCAs: clientCAs.Current(hello.Context()),
				ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13, NextProtos: protos,
			}, nil
		},
	}
}

// Client is the TLS of a client of the server named serverName: it
// presents client's certificate, and verifies the server's with the CA
// bundle roots, each handshake taking the files' current material. With
// no serverName it verifies no server.
func Client(client *Files[*tls.Certificate], roots *Files[*x509.CertPool], serverName string) *tls.Config {
	return &tls.Config{
		ServerName: serverName, MinVersion: tls.VersionTLS13,
		GetClientCertificate: func(info *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return client.Current(info.Context()), nil
		},
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if serverName == "" {
				return errors.New("tlsfiles: the client names no server to verify")
			}
			if len(rawCerts) == 0 {
				return errors.New("tlsfiles: server sent no certificate")
			}

			certs := make([]*x509.Certificate, 0, len(rawCerts))
			for _, asn1Data := range rawCerts {
				cert, err := x509.ParseCertificate(asn1Data)
				if err != nil {
					return err
				}
				certs = append(certs, cert)
			}

			intermediates := x509.NewCertPool()
			for _, cert := range certs[1:] {
				intermediates.AddCert(cert)
			}
			_, err := certs[0].Verify(x509.VerifyOptions{
				DNSName: serverName, Roots: roots.Current(context.Background()), Intermediates: intermediates,
			})
			return err
		},
	}
}

// Strict is config for a server that takes only TLS 1.3 clients with a
// certificate its client CAs verify: a clone of config that requires them,
// and whose GetConfigForClient, if any, requires them of the config it
// gives.
func Strict(config *tls.Config) *tls.Config {
	strict := config.Clone()
	strict.MinVersion, strict.ClientAuth = tls.VersionTLS13, tls.RequireAndVerifyClientCert
	if get := config.GetConfigForClient; get != nil {
		strict.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			c, err := get(hello)
			if c != nil {
				c = c.Clone()
				c.MinVersion, c.ClientAuth = tls.VersionTLS13, tls.RequireAndVerifyClientCert
			}
			return c, err
		}
	}
	return strict
}

// Admit is the check of a verified client certificate that admits one
// that carries one of ids as a URI or DNS SAN.
func Admit(ids []string) func(*x509.Certificate) error {
	return func(cert *x509.Certificate) error {
		sans := slices.Clone(cert.DNSNames)
		for _, u := range cert.URIs {
			sans = append(sans, u.String())
		}
		if !slices.ContainsFunc(sans, func(san string) bool { return slices.Contains(ids, san) }) {
			return fmt.Errorf("the client certificate's SANs %q are none of the admitted %q", sans, ids)
		}
		return nil
	}
}

// read is the content of each file at paths, and its file info.
func read(paths []string) ([][]byte, []os.FileInfo, error) {
	raw, seen := make([][]byte, len(paths)), make([]os.FileInfo, len(paths))
	for i, path := range paths {
		info, err := os.Stat(path)
		if err == nil {
			raw[i], err = os.ReadFile(path)
		}
		if err != nil {
			return nil, nil, err
		}
		seen[i] = info
	}
	return raw, seen, nil
}
