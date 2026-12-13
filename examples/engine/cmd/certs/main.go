// Command certs makes the engine example's development mTLS material in a
// directory (-out, ./certs), valid for a year: three CAs, each with the
// certificates it issues, each with its key (*-key.pem). The engine's CA
// (ca.pem) issues its server certificate for the names engine and
// localhost and the address 127.0.0.1 (engine.pem); the agent hosts' CA
// (agenthost-ca.pem) the agent host's client certificate (agenthost.pem),
// of the URI SAN spiffe://tacklr.example/agenthost;
// the applications' CA (app-ca.pem) an application's (app.pem). Neither
// client CA can issue a certificate the other listener takes. The
// sandbox's CA (sandbox-ca.pem) issues the supervisor's certificate for
// the name supervisor (supervisor.pem), which it serves and presents to
// the gateway; the gateway's, for the name gateway (gateway.pem); and the
// engine's client certificate of both, of the URI SAN
// spiffe://tacklr.example/engine (sandbox-client.pem). The
// containers' non-root users read the keys, so they are readable by all:
// the material is for development only.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"flag"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

func main() {
	out := flag.String("out", "certs", "the directory the material is written to")
	flag.Parse()
	if err := write(*out); err != nil {
		fmt.Fprintln(os.Stderr, "certs:", err)
		os.Exit(1)
	}
}

// write makes the material in dir.
func write(dir string) error {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	now := time.Now()
	issued := []struct {
		ca, name string
		leaf     *x509.Certificate
	}{
		{"ca", "engine", &x509.Certificate{
			Subject: pkix.Name{CommonName: "engine"}, DNSNames: []string{"engine", "localhost"}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}},
		{"agenthost-ca", "agenthost", &x509.Certificate{
			Subject: pkix.Name{CommonName: "agenthost"}, URIs: []*url.URL{{Scheme: "spiffe", Host: "tacklr.example", Path: "/agenthost"}},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}},
		{"app-ca", "app", &x509.Certificate{Subject: pkix.Name{CommonName: "app"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}},
		{"sandbox-ca", "supervisor", &x509.Certificate{
			Subject: pkix.Name{CommonName: "supervisor"}, DNSNames: []string{"supervisor"},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}},
		{"sandbox-ca", "gateway", &x509.Certificate{
			Subject: pkix.Name{CommonName: "gateway"}, DNSNames: []string{"gateway"},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}},
		{"sandbox-ca", "sandbox-client", &x509.Certificate{
			Subject: pkix.Name{CommonName: "engine"}, URIs: []*url.URL{{Scheme: "spiffe", Host: "tacklr.example", Path: "/engine"}},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}},
	}
	type authority struct {
		cert *x509.Certificate
		key  *ecdsa.PrivateKey
	}
	cas := map[string]authority{}
	for i, is := range issued {
		ca, ok := cas[is.ca]
		if !ok {
			caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			if err != nil {
				return err
			}
			template := &x509.Certificate{
				SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "tacklr example " + is.ca},
				NotBefore: now, NotAfter: now.AddDate(1, 0, 0),
				IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
			}
			caDER, err := x509.CreateCertificate(rand.Reader, template, template, &caKey.PublicKey, caKey)
			if err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(dir, is.ca+".pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o644); err != nil { //nolint:gosec // G306: a certificate, not a secret
				return err
			}
			ca = authority{cert: template, key: caKey}
			cas[is.ca] = ca
		}
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return err
		}
		is.leaf.SerialNumber, is.leaf.NotBefore, is.leaf.NotAfter, is.leaf.KeyUsage = big.NewInt(int64(i)+2), now, now.AddDate(1, 0, 0), x509.KeyUsageDigitalSignature
		der, err := x509.CreateCertificate(rand.Reader, is.leaf, ca.cert, &key.PublicKey, ca.key)
		if err != nil {
			return err
		}
		keyDER, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, is.name+".pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil { //nolint:gosec // G306: a certificate, not a secret
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, is.name+"-key.pem"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o644); err != nil { //nolint:gosec // G306: development keys the containers' non-root users read
			return err
		}
	}
	return nil
}
