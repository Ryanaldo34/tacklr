package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus/aws"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus/nats"
	"github.com/ryanaldo34/tacklr/engine/internal/envconfig"
	"github.com/ryanaldo34/tacklr/engine/internal/tlsfiles"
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
// again once they changed (tlsfiles). It fails with one error that names every variable that is
// missing or not valid.
func parseConfig(getenv func(string) string) (config, error) {
	env := &envconfig.Env{Getenv: getenv}

	c := config{
		addr:             env.Required("TACKLR_ADDR"),
		schema:           cmp.Or(getenv("TACKLR_LEDGER_SCHEMA"), "tacklr"),
		backoff:          env.Duration("TACKLR_BACKOFF"),
		agentHostAddr:    cmp.Or(getenv("TACKLR_AGENTHOST_ADDR"), ":7443"),
		attach:           env.Duration("TACKLR_AGENTHOST_ATTACH_TIMEOUT"),
		hostAPIAddr:      cmp.Or(getenv("TACKLR_HOSTAPI_ADDR"), ":8443"),
		subjectHeader:    cmp.Or(getenv("TACKLR_HOSTAPI_SUBJECT_HEADER"), "X-Tacklr-Subject"),
		claimsHeader:     cmp.Or(getenv("TACKLR_HOSTAPI_CLAIMS_HEADER"), "X-Tacklr-Claims"),
		bus:              cmp.Or(getenv("TACKLR_BUS"), "none"),
		subjectAttribute: cmp.Or(getenv("TACKLR_QUEUE_SUBJECT_ATTRIBUTE"), "subject"),
		claimsAttribute:  cmp.Or(getenv("TACKLR_QUEUE_CLAIMS_ATTRIBUTE"), "claims"),
	}
	if dsn := env.Required("TACKLR_LEDGER_DSN"); dsn != "" {
		ledger, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			env.Errs = append(env.Errs, errors.New("TACKLR_LEDGER_DSN is not a Postgres connection string"))
		}
		c.ledger = ledger
	}

	env.Required("TACKLR_TLS_CERT")
	env.Required("TACKLR_TLS_KEY")
	env.Required("TACKLR_AGENTHOST_CLIENT_CA")
	env.Required("TACKLR_HOSTAPI_CLIENT_CA")
	server := env.Pair("TACKLR_TLS_CERT", "TACKLR_TLS_KEY")
	c.agentHostTLS = tlsfiles.Listener(server, env.Pool("TACKLR_AGENTHOST_CLIENT_CA"), "h2")
	c.hostAPITLS = tlsfiles.Listener(server, env.Pool("TACKLR_HOSTAPI_CLIENT_CA"), "h2", "http/1.1")
	c.agentHosts = env.List("TACKLR_AGENTHOST_IDS")
	if gateways := getenv("TACKLR_HOSTAPI_GATEWAYS"); gateways != "" {
		if err := json.Unmarshal([]byte(gateways), &c.gateways); err != nil {
			env.Errs = append(env.Errs, errors.New(`TACKLR_HOSTAPI_GATEWAYS is a JSON array of certificate subjects, such as ["CN=gateway,O=Acme"]`))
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
			env.Errs = append(env.Errs, errors.New("AWS_REGION is required with TACKLR_BUS=aws"))
		}
		if c.aws.TopicARN == "" {
			env.Errs = append(env.Errs, errors.New("TACKLR_AWS_TOPIC_ARN is required with TACKLR_BUS=aws: the events, and the queue's rejections, are published on it"))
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
		roots, cert := env.Pool("NATS_CA"), env.Pair("NATS_CERT", "NATS_KEY")
		if roots != nil || cert != nil {
			c.nats.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		if roots != nil {
			c.nats.TLS.RootCAs = roots.Current(context.Background())
		}
		if cert != nil {
			c.nats.TLS.GetClientCertificate = func(info *tls.CertificateRequestInfo) (*tls.Certificate, error) {
				return cert.Current(info.Context()), nil
			}
		}
		if (getenv("NATS_CERT") == "") != (getenv("NATS_KEY") == "") {
			env.Errs = append(env.Errs, errors.New("NATS_CERT and NATS_KEY go together"))
		}
		if c.nats.URL == "" {
			env.Errs = append(env.Errs, errors.New("TACKLR_NATS_URL is required with TACKLR_BUS=nats"))
		}
		if (c.nats.Stream == "") != (c.nats.Consumer == "") {
			env.Errs = append(env.Errs, errors.New("TACKLR_NATS_STREAM and TACKLR_NATS_CONSUMER go together"))
		}
		if c.nats.Subject == "" {
			env.Errs = append(env.Errs, errors.New("TACKLR_NATS_SUBJECT is required with TACKLR_BUS=nats: the events, and the queue's rejections, are published on it"))
		}
	default:
		env.Errs = append(env.Errs, fmt.Errorf("TACKLR_BUS: %q is none, aws or nats", c.bus))
	}
	return c, env.Err()
}
