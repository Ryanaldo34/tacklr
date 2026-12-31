package engine

import (
	"errors"
	"reflect"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	gw "github.com/ryanaldo34/tacklr/internal/wire/gateway"
)

// TestHostCredentials_anAgentHostWithoutTheHookHasEveryCredentialExpired:
// a credential of an agent host with no credentials hook is expired.
func TestHostCredentials_anAgentHostWithoutTheHookHasEveryCredentialExpired(t *testing.T) {
	t.Parallel()
	// Arrange
	reg := registry.New(registry.Config{AgentHosts: []string{registrytest.ID}})
	if _, err := registrytest.Register(t, reg, registrytest.Manifest(), registrytest.Secrets(""), registrytest.Tools{}.Serve); err != nil {
		t.Fatal(err)
	}

	// Act
	_, err := hostCredentials{Registry: reg}.Get(t.Context(), "s1", "mcp:kb")

	// Assert
	if !errors.Is(err, fault.ErrAuthExpired) {
		t.Fatalf("a read %v; want it expired", err)
	}
}

// TestHostFiles_aCallIsTheAgentHostsResultOrWhyItCouldNotBeAsked: a file
// call is the result the agent host's fs hook answers, with a read's
// bytes; a hook that fails, or answers no file result, is a result of
// its error.
func TestHostFiles_aCallIsTheAgentHostsResultOrWhyItCouldNotBeAsked(t *testing.T) {
	t.Parallel()
	listed := gw.FileResult{Entries: []gw.DirEntry{{Name: "a.txt"}}}
	for name, tc := range map[string]struct {
		body   any
		failed *agenthost.Error
		want   gw.FileResult
		data   string
	}{
		"a result":          {agenthost.Raw(gw.Pack(listed, []byte("bytes"))), nil, listed, "bytes"},
		"a hook that fails": {nil, agenthost.ErrorOf(errors.New("the store is down")), gw.FileResult{Error: &gw.Error{Message: "the store is down"}}, ""},
		"no file result":    {agenthost.Raw("garbage"), nil, gw.FileResult{Error: &gw.Error{Message: "frame: body: invalid character 'g' looking for beginning of value"}}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			reg := registry.New(registry.Config{AgentHosts: []string{registrytest.ID}})
			hooks := func(agenthost.Envelope) (any, *agenthost.Error) { return tc.body, tc.failed }
			if _, err := registrytest.Register(t, reg, registrytest.Manifest(), registrytest.Secrets(""), registrytest.Tools{Hooks: hooks}.Serve); err != nil {
				t.Fatal(err)
			}

			// Act
			got, data := hostFiles{Registry: reg}.File(t.Context(), gw.FileCall{Op: gw.OpList, Mount: "notes"}, nil)

			// Assert
			if !reflect.DeepEqual(got, tc.want) || string(data) != tc.data {
				t.Fatalf("the call answered %+v %q; want %+v %q", got, data, tc.want, tc.data)
			}
		})
	}
}
