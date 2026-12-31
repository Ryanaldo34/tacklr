package envconfig_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/engine/internal/envconfig"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
)

func TestReadsTakeTheVariablesThatAreSet(t *testing.T) {
	s := tlstest.MountSecret(t, tlstest.NewAuthority(t))
	env := &envconfig.Env{Getenv: func(name string) string {
		return map[string]string{"ADDR": ":1", "WAIT": "2s", "N": "3", "IDS": "a, b c", "CA": s.CA, "CERT": s.Cert, "KEY": s.Key}[name]
	}}

	addr, wait, n, ids := env.Required("ADDR"), env.Duration("WAIT"), env.Int("N"), env.List("IDS")
	unsetWait, unsetN := env.Duration("UNSET"), env.Int("UNSET")
	pool, pair := env.Pool("CA"), env.Pair("CERT", "KEY")
	unsetPool, unsetPair := env.Pool("UNSET"), env.Pair("CERT", "UNSET")

	require.NoError(t, env.Err())
	require.Equal(t, ":1", addr)
	require.Equal(t, 2*time.Second, wait)
	require.Equal(t, 3, n)
	require.Equal(t, []string{"a", "b", "c"}, ids)
	require.Zero(t, unsetWait)
	require.Zero(t, unsetN)
	require.NotNil(t, pool.Current(t.Context()))
	require.NotNil(t, pair.Current(t.Context()))
	require.Nil(t, unsetPool)
	require.Nil(t, unsetPair)
}

func TestOneErrorNamesEveryVariableThatIsMissingOrNotValid(t *testing.T) {
	s := tlstest.MountSecret(t, tlstest.NewAuthority(t))
	missing := filepath.Join(t.TempDir(), "missing.pem")
	env := &envconfig.Env{Getenv: func(name string) string {
		return map[string]string{"WAIT": "soon", "N": "0", "CA": missing, "CERT": s.Cert, "KEY": s.CA}[name]
	}}

	env.Required("ADDR")
	env.Duration("WAIT")
	env.Int("N")
	env.Pool("CA")
	env.Pair("CERT", "KEY")

	require.ErrorIs(t, env.Err(), os.ErrNotExist)
	require.ErrorContains(t, env.Err(), "ADDR is required\n"+`WAIT: "soon" is not a duration such as 10s`+"\n"+`N: "0" is not a positive integer`+"\nCA: stat ")
	require.ErrorContains(t, env.Err(), "CERT and KEY: tls:")
}
