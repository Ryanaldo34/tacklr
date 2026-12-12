package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr/internal/engine/bus/aws"
	"github.com/ryanaldo34/tacklr/internal/engine/bus/nats"
)

// config is the engine's configuration: infrastructure only. What its
// sessions run, and every provider, brain, sandbox and MCP secret, comes
// from the agent host's registration.
type config struct {
	// addr is the process's stable address, which the ledger records as
	// the owner of the sessions it creates.
	addr string
	// ledger is the Postgres pool of the ledger, whose tables are in
	// schema.
	ledger *pgxpool.Config
	schema string
	// backoff is the first wait of a run, a job or the command queue that
	// failed before it runs again.
	backoff time.Duration
	// agentHostAddr is where agent hosts register, over agentHostTLS;
	// agentHosts are the URI or DNS SANs of the client certificates of
	// the agent hosts that may register; attach is how long the engine waits for an
	// agent host to attach a stream it asked for.
	agentHostAddr string
	agentHostTLS  *tls.Config
	agentHosts    []string
	attach        time.Duration
	// hostAPIAddr is where applications drive sessions, over hostAPITLS.
	// gateways are the subjects of the client certificates of gateways,
	// which name their caller in subjectHeader and claimsHeader.
	hostAPIAddr                 string
	hostAPITLS                  *tls.Config
	gateways                    []string
	subjectHeader, claimsHeader string
	// bus is the vendor of the event bus and the command queue: none,
	// aws or nats, configured by aws or nats. A vendor's bus always has
	// the event bus, which a queue's rejections are published on. A queue
	// message names its caller in its attributes subjectAttribute and
	// claimsAttribute.
	bus                               string
	aws                               aws.Config
	nats                              nats.Config
	subjectAttribute, claimsAttribute string
}

// parseConfig is the configuration in the environment getenv reads. TLS
// certificates, keys and CA bundles are paths of PEM files, which it
// reads, and which the listeners and the NATS client certificate read
// again once they changed (pemFiles). It fails with one error that names every variable that is
// missing or not valid.
func parseConfig(getenv func(string) string) (config, error) {
	var errs []error
	required := func(name string) string {
		v := getenv(name)
		if v == "" {
			errs = append(errs, fmt.Errorf("%s is required", name))
		}
		return v
	}
	duration := func(name string) time.Duration {
		v := getenv(name)
		if v == "" {
			return 0
		}
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			errs = append(errs, fmt.Errorf("%s: %q is not a duration such as 10s", name, v))
		}
		return d
	}
	pool := func(name string) *pemFiles[*x509.CertPool] {
		path := getenv(name)
		if path == "" {
			return nil
		}
		p, err := loadPEM(func(raw [][]byte) (*x509.CertPool, error) {
			p := x509.NewCertPool()
			if !p.AppendCertsFromPEM(raw[0]) {
				return nil, errors.New("the file holds no PEM certificate")
			}
			return p, nil
		}, path)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
		return p
	}
	pair := func(certName, keyName string) *pemFiles[*tls.Certificate] {
		certPath, keyPath := getenv(certName), getenv(keyName)
		if certPath == "" || keyPath == "" {
			return nil
		}
		p, err := loadPEM(func(raw [][]byte) (*tls.Certificate, error) {
			cert, err := tls.X509KeyPair(raw[0], raw[1])
			return &cert, err
		}, certPath, keyPath)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s and %s: %w", certName, keyName, err))
		}
		return p
	}

	c := config{
		addr:             required("TACKLR_ADDR"),
		schema:           cmp.Or(getenv("TACKLR_LEDGER_SCHEMA"), "tacklr"),
		backoff:          duration("TACKLR_BACKOFF"),
		agentHostAddr:    cmp.Or(getenv("TACKLR_AGENTHOST_ADDR"), ":7443"),
		attach:           duration("TACKLR_AGENTHOST_ATTACH_TIMEOUT"),
		hostAPIAddr:      cmp.Or(getenv("TACKLR_HOSTAPI_ADDR"), ":8443"),
		subjectHeader:    cmp.Or(getenv("TACKLR_HOSTAPI_SUBJECT_HEADER"), "X-Tacklr-Subject"),
		claimsHeader:     cmp.Or(getenv("TACKLR_HOSTAPI_CLAIMS_HEADER"), "X-Tacklr-Claims"),
		bus:              cmp.Or(getenv("TACKLR_BUS"), "none"),
		subjectAttribute: cmp.Or(getenv("TACKLR_QUEUE_SUBJECT_ATTRIBUTE"), "subject"),
		claimsAttribute:  cmp.Or(getenv("TACKLR_QUEUE_CLAIMS_ATTRIBUTE"), "claims"),
	}
	if dsn := required("TACKLR_LEDGER_DSN"); dsn != "" {
		ledger, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			errs = append(errs, errors.New("TACKLR_LEDGER_DSN is not a Postgres connection string"))
		}
		c.ledger = ledger
	}

	required("TACKLR_TLS_CERT")
	required("TACKLR_TLS_KEY")
	required("TACKLR_AGENTHOST_CLIENT_CA")
	required("TACKLR_HOSTAPI_CLIENT_CA")
	server := pair("TACKLR_TLS_CERT", "TACKLR_TLS_KEY")
	c.agentHostTLS = listenerTLS(server, pool("TACKLR_AGENTHOST_CLIENT_CA"), "h2")
	c.hostAPITLS = listenerTLS(server, pool("TACKLR_HOSTAPI_CLIENT_CA"), "h2", "http/1.1")
	if ids := required("TACKLR_AGENTHOST_IDS"); ids != "" {
		c.agentHosts = strings.FieldsFunc(ids, func(r rune) bool { return r == ',' || unicode.IsSpace(r) })
	}
	if gateways := getenv("TACKLR_HOSTAPI_GATEWAYS"); gateways != "" {
		if err := json.Unmarshal([]byte(gateways), &c.gateways); err != nil {
			errs = append(errs, errors.New(`TACKLR_HOSTAPI_GATEWAYS is a JSON array of certificate subjects, such as ["CN=gateway,O=Acme"]`))
		}
	}

	switch c.bus {
	case "none":
	case "aws":
		c.aws = aws.Config{
			Region:   cmp.Or(getenv("AWS_REGION"), getenv("AWS_DEFAULT_REGION")),
			Endpoint: getenv("AWS_ENDPOINT_URL"),
			TopicARN: getenv("TACKLR_AWS_TOPIC_ARN"),
			QueueURL: getenv("TACKLR_AWS_QUEUE_URL"),
		}
		if c.aws.Region == "" {
			errs = append(errs, errors.New("AWS_REGION is required with TACKLR_BUS=aws"))
		}
		if c.aws.TopicARN == "" {
			errs = append(errs, errors.New("TACKLR_AWS_TOPIC_ARN is required with TACKLR_BUS=aws: the events, and the queue's rejections, are published on it"))
		}
	case "nats":
		c.nats = nats.Config{
			URL:      getenv("TACKLR_NATS_URL"),
			User:     getenv("NATS_USER"),
			Password: getenv("NATS_PASSWORD"),
			Token:    getenv("NATS_TOKEN"),
			Subject:  getenv("TACKLR_NATS_SUBJECT"),
			Stream:   getenv("TACKLR_NATS_STREAM"),
			Consumer: getenv("TACKLR_NATS_CONSUMER"),
		}
		roots, cert := pool("NATS_CA"), pair("NATS_CERT", "NATS_KEY")
		if roots != nil || cert != nil {
			c.nats.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		if roots != nil {
			c.nats.TLS.RootCAs = roots.value
		}
		if cert != nil {
			c.nats.TLS.GetClientCertificate = func(info *tls.CertificateRequestInfo) (*tls.Certificate, error) {
				return cert.current(info.Context()), nil
			}
		}
		if (getenv("NATS_CERT") == "") != (getenv("NATS_KEY") == "") {
			errs = append(errs, errors.New("NATS_CERT and NATS_KEY go together"))
		}
		if c.nats.URL == "" {
			errs = append(errs, errors.New("TACKLR_NATS_URL is required with TACKLR_BUS=nats"))
		}
		if (c.nats.Stream == "") != (c.nats.Consumer == "") {
			errs = append(errs, errors.New("TACKLR_NATS_STREAM and TACKLR_NATS_CONSUMER go together"))
		}
		if c.nats.Subject == "" {
			errs = append(errs, errors.New("TACKLR_NATS_SUBJECT is required with TACKLR_BUS=nats: the events, and the queue's rejections, are published on it"))
		}
	default:
		errs = append(errs, fmt.Errorf("TACKLR_BUS: %q is none, aws or nats", c.bus))
	}
	return c, errors.Join(errs...)
}

// listenerTLS is the TLS of a listener that serves server's certificate
// over TLS 1.3, with the ALPN protocols protos, to clients whose
// certificate clientCAs verifies. Each handshake takes the files' current
// material.
func listenerTLS(server *pemFiles[*tls.Certificate], clientCAs *pemFiles[*x509.CertPool], protos ...string) *tls.Config {
	return &tls.Config{
		ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13, NextProtos: protos,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			return &tls.Config{
				Certificates: []tls.Certificate{*server.current(hello.Context())}, ClientCAs: clientCAs.current(hello.Context()),
				ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13, NextProtos: protos,
			}, nil
		},
	}
}

// pemFiles is what parse made of the PEM files at paths, which current
// makes again once any of them changed: its path resolves to another file,
// as a rename over it or the swap of a Kubernetes secret's ..data link
// does, or the file's size or modification time changed. Checking at each
// use, rather than on a timer, takes rotated files at the next handshake
// with no goroutine to stop, for a few stat calls a handshake.
type pemFiles[T any] struct {
	paths []string
	parse func(raw [][]byte) (T, error)

	mu    sync.Mutex
	seen  []os.FileInfo
	value T
}

// loadPEM is the pemFiles of paths, parsed by parse. It fails when a file
// cannot be read or parse fails.
func loadPEM[T any](parse func(raw [][]byte) (T, error), paths ...string) (*pemFiles[T], error) {
	raw, seen, err := readPEM(paths)
	if err != nil {
		return nil, err
	}
	value, err := parse(raw)
	if err != nil {
		return nil, err
	}
	return &pemFiles[T]{paths: paths, parse: parse, seen: seen, value: value}, nil
}

// current is what parse makes of the files now. Files that changed but do
// not read or parse, such as half-written ones, leave the last good value
// in place with a warning, and are read again once they change again.
func (f *pemFiles[T]) current(ctx context.Context) T {
	f.mu.Lock()
	defer f.mu.Unlock()
	if slices.EqualFunc(f.paths, f.seen, func(path string, seen os.FileInfo) bool {
		now, err := os.Stat(path)
		return err == nil && os.SameFile(now, seen) && now.Size() == seen.Size() && now.ModTime().Equal(seen.ModTime())
	}) {
		return f.value
	}
	raw, seen, err := readPEM(f.paths)
	var value T
	if err == nil {
		f.seen = seen
		value, err = f.parse(raw)
	}
	if err != nil {
		slog.WarnContext(ctx, "the engine keeps its last good TLS material: the files changed but do not load", "files", f.paths, "error", err)
		return f.value
	}
	f.value = value
	return value
}

// readPEM is the content of each file at paths, and its file info.
func readPEM(paths []string) ([][]byte, []os.FileInfo, error) {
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
