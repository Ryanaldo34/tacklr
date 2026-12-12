package vfs

import (
	"cmp"
	"net/http"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/rest"
)

// apiClient is a REST API client (Google, Graph) at base (def when base is
// empty) that authenticates with holder, the user's credential: a token
// the API refuses even once refreshed is a *credential.Expired naming it,
// and any other error reply its StatusErr.
func apiClient(holder *Holder, base, def string, httpClient *http.Client) rest.Client {
	return rest.Client{
		Base:    cmp.Or(base, def),
		HTTP:    cmp.Or(httpClient, http.DefaultClient),
		Token:   holder.Token,
		Refresh: holder.Refresh,
		MapError: func(e *rest.Error) error {
			if e.Code == http.StatusUnauthorized {
				return &credential.Expired{Credentials: []string{holder.Name}}
			}
			return StatusErr(e.Code, e)
		},
	}
}
