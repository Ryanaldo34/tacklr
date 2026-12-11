package main

import (
	"cmp"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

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
	// attach is how long the engine waits for an agent host to attach a
	// stream it asked for.
	agentHostAddr string
	agentHostTLS  *tls.Config
	attach        time.Duration
	// hostAPIAddr is where applications drive sessions, over hostAPITLS.
	// gateways are the subjects of the client certificates of gateways,
	// which name their caller in subjectHeader and claimsHeader.
	hostAPIAddr                 string
	hostAPITLS                  *tls.Config
	gateways                    []string
	subjectHeader, claimsHeader string
	// bus is the vendor of the event bus and the command queue: none,
	// aws or nats, configured by aws or nats. A queue message names its
	// caller in its attributes subjectAttribute and claimsAttribute.
	bus                               string
	aws                               aws.Config
	nats                              nats.Config
	subjectAttribute, claimsAttribute string
}

// parseConfig is the configuration in the environment getenv reads. TLS
// certificates, keys and CA bundles are paths of PEM files, which it
// reads. It fails with one error that names every variable that is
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
	pool := func(name string) *x509.CertPool {
		path := getenv(name)
		if path == "" {
			return nil
		}
		raw, err := os.ReadFile(path)
		p := x509.NewCertPool()
		if err == nil && !p.AppendCertsFromPEM(raw) {
			err = errors.New("the file holds no PEM certificate")
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
		return p
	}
	pair := func(certName, keyName string) []tls.Certificate {
		certPath, keyPath := getenv(certName), getenv(keyName)
		if certPath == "" || keyPath == "" {
			return nil
		}
		cert, err := tls.LoadX509KeyPair(certPath, keyPath)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s and %s: %w", certName, keyName, err))
			return nil
		}
		return []tls.Certificate{cert}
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
	c.agentHostTLS = &tls.Config{Certificates: server, ClientCAs: pool("TACKLR_AGENTHOST_CLIENT_CA"), ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}
	c.hostAPITLS = &tls.Config{Certificates: server, ClientCAs: pool("TACKLR_HOSTAPI_CLIENT_CA"), ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}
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
		if c.aws.TopicARN == "" && c.aws.QueueURL == "" {
			errs = append(errs, errors.New("TACKLR_AWS_TOPIC_ARN, TACKLR_AWS_QUEUE_URL or both are required with TACKLR_BUS=aws"))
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
		if roots, certs := pool("NATS_CA"), pair("NATS_CERT", "NATS_KEY"); roots != nil || certs != nil {
			c.nats.TLS = &tls.Config{RootCAs: roots, Certificates: certs, MinVersion: tls.VersionTLS12}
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
		if c.nats.Subject == "" && c.nats.Stream == "" {
			errs = append(errs, errors.New("TACKLR_NATS_SUBJECT, TACKLR_NATS_STREAM with TACKLR_NATS_CONSUMER, or both are required with TACKLR_BUS=nats"))
		}
	default:
		errs = append(errs, fmt.Errorf("TACKLR_BUS: %q is none, aws or nats", c.bus))
	}
	return c, errors.Join(errs...)
}
