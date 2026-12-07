package mount_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

func TestExpiredIsErrAuthExpiredAndNamesItsCredentials(t *testing.T) {
	err := error(&mount.Expired{Credentials: []string{"drive"}})

	require.ErrorIs(t, err, mount.ErrAuthExpired)
	require.Contains(t, err.Error(), "drive")
}
