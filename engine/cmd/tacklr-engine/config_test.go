package main

import (
	"crypto/tls"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus/aws"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
)

// minimal is the environment of every required variable, with the files
// of f, and extra.
func minimal(f tlstest.Secret, extra map[string]string) func(string) string {
	env := map[string]string{
		"TACKLR_ADDR":                "engine-0:8443",
		"TACKLR_LEDGER_DSN":          "postgres://tacklr:tacklr@db:5432/tacklr",
		"TACKLR_TLS_CERT":            f.Cert,
		"TACKLR_TLS_KEY":             f.Key,
		"TACKLR_AGENTHOST_CLIENT_CA": f.CA,
		"TACKLR_AGENTHOST_IDS":       "spiffe://acme.org/ns/agents/sa/support-bot, agents.acme.org",
		"TACKLR_HOSTAPI_CLIENT_CA":   f.CA,
	}
	maps.Copy(env, extra)
	return func(name string) string { return env[name] }
}

// TestParseConfig_theRequiredVariablesAloneTakeTheDefaults: an environment
// of the required variables is the engine's address, its ledger, its
// agent hosts, and both listeners on their default ports with the
// engine's certificate, each
// requiring TLS 1.3 and a client certificate its CA bundle verifies; no
// bus, and the default headers and attributes callers are named in.
func TestParseConfig_theRequiredVariablesAloneTakeTheDefaults(t *testing.T) {
	t.Parallel()
	// Arrange
	f := tlstest.MountSecret(t, tlstest.NewAuthority(t))

	// Act
	c, err := parseConfig(minimal(f, nil))

	// Assert
	if err != nil {
		t.Fatal(err)
	}
	if c.addr != "engine-0:8443" || c.ledger.ConnConfig.Host != "db" || c.schema != "tacklr" || c.backoff != 0 || c.attach != 0 {
		t.Fatalf("addr %q, ledger host %q, schema %q, backoff %v, attach %v; want the address, the ledger at db in tacklr and the engine's own waits", c.addr, c.ledger.ConnConfig.Host, c.schema, c.backoff, c.attach)
	}
	if c.agentHostAddr != ":7443" || c.hostAPIAddr != ":8443" || c.bus != "none" || c.gateways != nil || !slices.Equal(c.agentHosts, []string{"spiffe://acme.org/ns/agents/sa/support-bot", "agents.acme.org"}) {
		t.Fatalf("agent hosts %v on %q, host API on %q, bus %q, gateways %v; want the SPIFFE ID and the DNS name on :7443, :8443, none and none", c.agentHosts, c.agentHostAddr, c.hostAPIAddr, c.bus, c.gateways)
	}
	if c.subjectHeader != "X-Tacklr-Subject" || c.claimsHeader != "X-Tacklr-Claims" || c.subjectAttribute != "subject" || c.claimsAttribute != "claims" {
		t.Fatalf("headers %q %q, attributes %q %q; want the defaults", c.subjectHeader, c.claimsHeader, c.subjectAttribute, c.claimsAttribute)
	}
	for name, cfg := range map[string]*tls.Config{"agent host": c.agentHostTLS, "host API": c.hostAPITLS} {
		handshake, err := cfg.GetConfigForClient(&tls.ClientHelloInfo{})
		if err != nil || len(handshake.Certificates) != 1 || handshake.ClientCAs == nil || handshake.ClientAuth != tls.RequireAndVerifyClientCert || handshake.MinVersion != tls.VersionTLS13 {
			t.Fatalf("the %s listener's TLS %+v %v; want the engine's certificate, verified client certificates and TLS 1.3", name, handshake, err)
		}
	}
}

// TestParseConfig_everyOptionalVariableConfiguresItsSetting: the ledger's
// schema, the waits, the listeners' addresses, the gateways and the
// headers and attributes callers are named in come from their variables,
// and the bus from its vendor's: AWS's region, endpoint, topic and queue;
// NATS's server, subjects, stream, credentials and TLS.
func TestParseConfig_everyOptionalVariableConfiguresItsSetting(t *testing.T) {
	t.Parallel()
	// Arrange
	f := tlstest.MountSecret(t, tlstest.NewAuthority(t))
	common := map[string]string{
		"TACKLR_LEDGER_SCHEMA":            "ledger",
		"TACKLR_BACKOFF":                  "2s",
		"TACKLR_AGENTHOST_ADDR":           ":9001",
		"TACKLR_AGENTHOST_ATTACH_TIMEOUT": "5s",
		"TACKLR_HOSTAPI_ADDR":             ":9002",
		"TACKLR_HOSTAPI_GATEWAYS":         `["CN=gateway,O=Acme"]`,
		"TACKLR_HOSTAPI_SUBJECT_HEADER":   "X-Caller",
		"TACKLR_HOSTAPI_CLAIMS_HEADER":    "X-Claims",
		"TACKLR_QUEUE_SUBJECT_ATTRIBUTE":  "caller",
		"TACKLR_QUEUE_CLAIMS_ATTRIBUTE":   "caller_claims",
	}
	awsEnv := maps.Clone(common)
	maps.Copy(awsEnv, map[string]string{
		"TACKLR_BUS": "aws", "AWS_DEFAULT_REGION": "eu-west-1", "AWS_ENDPOINT_URL": "http://localstack:4566",
		"TACKLR_AWS_TOPIC_ARN": "arn:aws:sns:eu-west-1:1:events.fifo", "TACKLR_AWS_QUEUE_URL": "http://localstack:4566/1/commands.fifo",
	})
	natsEnv := maps.Clone(common)
	maps.Copy(natsEnv, map[string]string{
		"TACKLR_BUS": "nats", "TACKLR_NATS_URL": "tls://nats:4222", "TACKLR_NATS_SUBJECT": "tacklr.events",
		"TACKLR_NATS_STREAM": "COMMANDS", "TACKLR_NATS_CONSUMER": "engine",
		"NATS_USER": "engine", "NATS_PASSWORD": "secret", "NATS_CA": f.CA, "NATS_CERT": f.Cert, "NATS_KEY": f.Key,
	})

	// Act
	viaAWS, awsErr := parseConfig(minimal(f, awsEnv))
	viaNATS, natsErr := parseConfig(minimal(f, natsEnv))

	// Assert
	if awsErr != nil || natsErr != nil {
		t.Fatalf("aws %v, nats %v; want both valid", awsErr, natsErr)
	}
	for _, c := range []config{viaAWS, viaNATS} {
		if c.schema != "ledger" || c.backoff != 2*time.Second || c.attach != 5*time.Second || c.agentHostAddr != ":9001" || c.hostAPIAddr != ":9002" {
			t.Fatalf("schema %q, backoff %v, attach %v, listeners %q %q; want their variables'", c.schema, c.backoff, c.attach, c.agentHostAddr, c.hostAPIAddr)
		}
		if !slices.Equal(c.gateways, []string{"CN=gateway,O=Acme"}) || c.subjectHeader != "X-Caller" || c.claimsHeader != "X-Claims" || c.subjectAttribute != "caller" || c.claimsAttribute != "caller_claims" {
			t.Fatalf("gateways %v, headers %q %q, attributes %q %q; want their variables'", c.gateways, c.subjectHeader, c.claimsHeader, c.subjectAttribute, c.claimsAttribute)
		}
	}
	if want := (aws.Config{Region: "eu-west-1", Endpoint: "http://localstack:4566", TopicARN: "arn:aws:sns:eu-west-1:1:events.fifo", QueueURL: "http://localstack:4566/1/commands.fifo"}); viaAWS.bus != "aws" || viaAWS.aws != want {
		t.Fatalf("bus %q %+v; want aws %+v", viaAWS.bus, viaAWS.aws, want)
	}
	n := viaNATS.nats
	if viaNATS.bus != "nats" || n.URL != "tls://nats:4222" || n.Subject != "tacklr.events" || n.Stream != "COMMANDS" || n.Consumer != "engine" || n.User != "engine" || n.Password != "secret" {
		t.Fatalf("bus %q %+v; want nats with its variables'", viaNATS.bus, n)
	}
	if n.TLS == nil || n.TLS.RootCAs == nil || n.TLS.GetClientCertificate == nil {
		t.Fatalf("nats TLS %+v; want NATS_CA's roots and NATS_CERT's client certificate", n.TLS)
	}
	if cert, err := n.TLS.GetClientCertificate(&tls.CertificateRequestInfo{}); err != nil || len(cert.Certificate) != 1 {
		t.Fatalf("nats client certificate %v %v; want NATS_CERT's", cert, err)
	}
}

// TestParseConfig_oneErrorNamesEveryVariableThatIsMissingOrNotValid: an
// environment the engine cannot start with fails with one error that
// names each variable at fault.
func TestParseConfig_oneErrorNamesEveryVariableThatIsMissingOrNotValid(t *testing.T) {
	t.Parallel()
	f := tlstest.MountSecret(t, tlstest.NewAuthority(t))
	notPEM := filepath.Join(t.TempDir(), "empty.pem")
	if err := os.WriteFile(notPEM, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		env  func(string) string
		want []string
	}{
		{
			name: "an empty environment names every required variable",
			env:  func(string) string { return "" },
			want: []string{"TACKLR_ADDR is required", "TACKLR_LEDGER_DSN is required", "TACKLR_TLS_CERT is required", "TACKLR_TLS_KEY is required", "TACKLR_AGENTHOST_CLIENT_CA is required", "TACKLR_HOSTAPI_CLIENT_CA is required", "TACKLR_AGENTHOST_IDS is required"},
		},
		{
			name: "values that are not valid name their variables",
			env: minimal(f, map[string]string{
				"TACKLR_LEDGER_DSN": "postgres://db:notaport/x", "TACKLR_BACKOFF": "soon", "TACKLR_AGENTHOST_ATTACH_TIMEOUT": "-1s",
				"TACKLR_TLS_KEY": f.CA, "TACKLR_AGENTHOST_CLIENT_CA": notPEM, "TACKLR_HOSTAPI_CLIENT_CA": filepath.Join(t.TempDir(), "missing.pem"),
				"TACKLR_HOSTAPI_GATEWAYS": "CN=gateway", "TACKLR_BUS": "kafka",
			}),
			want: []string{"TACKLR_LEDGER_DSN is not", "TACKLR_BACKOFF", "TACKLR_AGENTHOST_ATTACH_TIMEOUT", "TACKLR_TLS_CERT and TACKLR_TLS_KEY", "TACKLR_AGENTHOST_CLIENT_CA: the file holds no PEM", "TACKLR_HOSTAPI_CLIENT_CA: stat", "TACKLR_HOSTAPI_GATEWAYS", "TACKLR_BUS"},
		},
		{
			name: "aws needs a region and a topic, even with a queue",
			env:  minimal(f, map[string]string{"TACKLR_BUS": "aws", "TACKLR_AWS_QUEUE_URL": "http://localstack:4566/1/commands.fifo"}),
			want: []string{"AWS_REGION is required", "TACKLR_AWS_TOPIC_ARN is required"},
		},
		{
			name: "nats needs a server, a subject even with a queue, a whole queue and a whole client certificate",
			env:  minimal(f, map[string]string{"TACKLR_BUS": "nats", "TACKLR_NATS_CONSUMER": "engine", "NATS_CERT": f.Cert}),
			want: []string{"TACKLR_NATS_URL is required", "TACKLR_NATS_STREAM and TACKLR_NATS_CONSUMER go together", "TACKLR_NATS_SUBJECT is required", "NATS_CERT and NATS_KEY go together"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// Act
			_, err := parseConfig(tt.env)

			// Assert
			if err == nil {
				t.Fatal("parsed; want an error")
			}
			if lines := strings.Split(err.Error(), "\n"); len(lines) != len(tt.want) {
				t.Fatalf("%d problems:\n%v\nwant %d: %q", len(lines), err, len(tt.want), tt.want)
			}
			for _, want := range tt.want {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("%v\nnames no %q", err, want)
				}
			}
		})
	}
}
