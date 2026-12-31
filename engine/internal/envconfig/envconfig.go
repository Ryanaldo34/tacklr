// Package envconfig reads a process's configuration from its environment
// and collects every variable that is missing or not valid, so one error
// names them all.
package envconfig

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/ryanaldo34/tacklr/engine/internal/tlsfiles"
)

// Env reads the environment of Getenv. Each read that fails adds its
// problem to Errs.
type Env struct {
	Getenv func(string) string
	Errs   []error
}

// Required is the variable name, which must be set.
func (e *Env) Required(name string) string {
	v := e.Getenv(name)
	if v == "" {
		e.Errs = append(e.Errs, fmt.Errorf("%s is required", name))
	}
	return v
}

// Duration is the duration in name, such as 10s, or zero when it is not
// set.
func (e *Env) Duration(name string) time.Duration {
	v := e.Getenv(name)
	if v == "" {
		return 0
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		e.Errs = append(e.Errs, fmt.Errorf("%s: %q is not a duration such as 10s", name, v))
	}
	return d
}

// Int is the positive integer in name, or zero when it is not set.
func (e *Env) Int(name string) int {
	v := e.Getenv(name)
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		e.Errs = append(e.Errs, fmt.Errorf("%s: %q is not a positive integer", name, v))
	}
	return n
}

// List is the comma- or space-separated values of name, which must be
// set.
func (e *Env) List(name string) []string {
	return strings.FieldsFunc(e.Required(name), func(r rune) bool { return r == ',' || unicode.IsSpace(r) })
}

// Pool is the CA bundle in the PEM file at the path in name, or nil when
// it is not set.
func (e *Env) Pool(name string) *tlsfiles.Files[*x509.CertPool] {
	path := e.Getenv(name)
	if path == "" {
		return nil
	}
	p, err := tlsfiles.Pool(path)
	if err != nil {
		e.Errs = append(e.Errs, fmt.Errorf("%s: %w", name, err))
	}
	return p
}

// Pair is the certificate and key in the PEM files at the paths in
// certName and keyName, or nil when either is not set.
func (e *Env) Pair(certName, keyName string) *tlsfiles.Files[*tls.Certificate] {
	certPath, keyPath := e.Getenv(certName), e.Getenv(keyName)
	if certPath == "" || keyPath == "" {
		return nil
	}
	p, err := tlsfiles.Pair(certPath, keyPath)
	if err != nil {
		e.Errs = append(e.Errs, fmt.Errorf("%s and %s: %w", certName, keyName, err))
	}
	return p
}

// Err is every problem the reads found, one a line, or nil.
func (e *Env) Err() error {
	return errors.Join(e.Errs...)
}
