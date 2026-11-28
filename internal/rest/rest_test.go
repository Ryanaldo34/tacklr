package rest_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/rest"
)

func TestACallThatCannotBeSentFails(t *testing.T) {
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	cases := map[string]struct {
		client rest.Client
		method string
	}{
		"a method that is not valid": {rest.Client{Base: "http://127.0.0.1/", HTTP: http.DefaultClient, Token: func() string { return "t" }}, "NOT VALID"},
		"an API that is gone":        {rest.Client{Base: gone.URL + "/", HTTP: http.DefaultClient, Token: func() string { return "t" }}, http.MethodGet},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			err := c.client.Call(t.Context(), c.method, "files", nil, nil, nil)

			require.Error(t, err)
		})
	}
}
