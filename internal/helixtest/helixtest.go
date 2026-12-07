// Package helixtest runs a Helix server for a live test. Each Start is a
// server of the test's own, removed when the test ends, so no test sees
// another's data.
package helixtest

import (
	"context"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Image is the Helix server the live tests run against.
const Image = "ghcr.io/helixdb/helixdb:v0.0.12"

// Start runs a Helix server for t and returns its base URL.
func Start(t testing.TB) string {
	t.Helper()
	ctx := context.Background()
	ctr, err := testcontainers.Run(ctx, Image,
		testcontainers.WithExposedPorts("8080/tcp"),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/readyz").WithPort("8080/tcp").WithStartupTimeout(2*time.Minute)),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("helix container: %v", err)
	}
	url, err := ctr.PortEndpoint(ctx, "8080/tcp", "http")
	if err != nil {
		t.Fatalf("helix container: %v", err)
	}
	return url
}
