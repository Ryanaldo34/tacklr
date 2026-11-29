package mount_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

func TestAliasIsTheNameElseTheAbsolutePoint(t *testing.T) {
	cases := map[string]struct {
		binding mount.Binding
		want    string
	}{
		"a name":                 {mount.Binding{Point: "/other", Params: map[string]string{mount.ParamName: " drive "}}, "drive"},
		"an absolute point":      {mount.Binding{Point: "/contracts/"}, "contracts"},
		"a relative point":       {mount.Binding{Point: "contracts"}, ""},
		"neither name nor point": {mount.Binding{}, ""},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			alias := c.binding.Alias()

			require.Equal(t, c.want, alias)
		})
	}
}
