package pgschema_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/internal/pgschema"
)

// TestName_isTheTrimmedIdentifierOrTheDefault: an empty schema is the
// default, a plain identifier is kept without its spaces, and one that
// would need quoting fails.
func TestName_isTheTrimmedIdentifierOrTheDefault(t *testing.T) {
	t.Parallel()

	empty, emptyErr := pgschema.Name(" ")
	plain, plainErr := pgschema.Name(" tenant_1 ")
	_, bad := pgschema.Name("a; DROP TABLE x")

	if empty != pgschema.Default || plain != "tenant_1" || emptyErr != nil || plainErr != nil || bad == nil {
		t.Fatalf("names %q %v, %q %v, bad %v; want the default, tenant_1, then an error", empty, emptyErr, plain, plainErr, bad)
	}
}
