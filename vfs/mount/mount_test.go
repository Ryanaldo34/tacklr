package mount_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

func TestAliasIsTheTrimmedName(t *testing.T) {
	cases := map[string]struct {
		binding mount.Binding
		want    string
	}{
		"a name":  {mount.Binding{Params: map[string]string{mount.ParamName: " drive "}}, "drive"},
		"no name": {mount.Binding{}, ""},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			alias := c.binding.Alias()

			require.Equal(t, c.want, alias)
		})
	}
}

func TestExpiredIsErrAuthExpiredAndNamesItsCredentials(t *testing.T) {
	err := error(&mount.Expired{Credentials: []string{"drive"}})

	require.ErrorIs(t, err, mount.ErrAuthExpired)
	require.Contains(t, err.Error(), "drive")
}
