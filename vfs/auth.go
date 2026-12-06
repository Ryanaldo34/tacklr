package vfs

import (
	"cmp"
	"fmt"
	"net/http"

	"github.com/ryanaldo34/tacklr/internal/rest"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Microsoft account kinds for Graph / ParamAccount.
// Organization (SharePoint / OneDrive for Business) is the default.
const (
	AccountOrganization = "organization"
	AccountPersonal     = "personal"
)

// apiClient is a REST API client (Google, Graph) at base (def when base is
// empty) that authenticates with holder, the user's credential: a token
// the API refuses even once refreshed is ErrAuthExpired, and any other
// error reply its StatusErr.
func apiClient(holder *mount.TokenHolder, base, def string, httpClient *http.Client) rest.Client {
	return rest.Client{
		Base:  cmp.Or(base, def),
		HTTP:  cmp.Or(httpClient, http.DefaultClient),
		Token: holder,
		MapError: func(e *rest.Error) error {
			if e.Code == http.StatusUnauthorized {
				return fmt.Errorf("%w: %w", ErrAuthExpired, e)
			}
			return StatusErr(e.Code, e)
		},
	}
}
