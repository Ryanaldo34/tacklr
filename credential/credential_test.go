package credential_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/credential"
)

func TestNamedNamesAnyExpiryAndKeepsOtherErrors(t *testing.T) {
	expired := credential.Named("drive", fmt.Errorf("host: %w", credential.ErrExpired))

	require.Equal(t, &credential.Expired{Credentials: []string{"drive"}}, expired)
	require.ErrorIs(t, expired, credential.ErrExpired)
	require.EqualError(t, expired, "credential expired: [drive]")
	require.Equal(t, errDown, credential.Named("drive", errDown))
}
