// Package pgschema is the schema rule of Tacklr's Postgres stores, which
// share a host's pool and may share its schema.
package pgschema

import (
	"fmt"
	"regexp"
	"strings"
)

// Default holds a store's tables when its options name no schema.
const Default = "tacklr"

var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Name is schema without spaces, or Default when it is empty. It fails
// for a name that is not a plain identifier, which a store writes into
// its SQL.
func Name(schema string) (string, error) {
	name := strings.TrimSpace(schema)
	if name == "" {
		return Default, nil
	}
	if !identifier.MatchString(name) {
		return "", fmt.Errorf("postgres: schema %q is not a valid identifier", schema)
	}
	return name, nil
}
