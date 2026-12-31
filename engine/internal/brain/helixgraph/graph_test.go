package helixgraph_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/google/uuid"
	helix "github.com/helixdb/helix-db/sdks/go"

	"github.com/ryanaldo34/tacklr/engine/internal/brain/helixgraph"
	"github.com/ryanaldo34/tacklr/engine/internal/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/proxytest"
)

// TestOpen_failsUntilHelixHasBuiltEveryIndex: Open fails on a bad index
// receipt, a refused or malformed build status, or a stopped build; it
// tries again through a reset connection, a gateway error, a conflict and
// a running build until every index is active, and gives up when ctx ends.
func TestOpen_failsUntilHelixHasBuiltEveryIndex(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "{}") }))
	t.Cleanup(backend.Close)
	p := proxyTo(t, backend.URL)
	create, status := "brain_create_indexes", "brain_index_operation"
	op := uuid.NewString()
	accepted := answer(create, http.StatusOK, `{"text":{"kind":"accepted","operation_id":"`+op+`","index_id":"1","generation":"1"},`+
		`"tenant":{"kind":"existing_operation","operation_id":"`+op+`"},"object_id":{"kind":"already_active","index_id":"2","generation":"1"}}`)
	build := func(state string) string {
		return `{"op":{"status":"` + state + `","blocker_code":"invalid_source_data","operation_id":"` + op + `","index_id":"1","generation":"1","operation_kind":"build","family":"text","stage":"scan","attempt":1,"progress":{"entities":"0","input_bytes":"0","output_operations":"0","output_bytes":"0"}}}`
	}
	once := func(r proxytest.Rule) proxytest.Rule { r.Once = true; return r }
	opts := options()

	errs := map[string]error{}
	for name, rules := range map[string][]proxytest.Rule{
		"a bad receipt":      {answer(create, http.StatusOK, `{"text":{"kind":"unknown"}}`)},
		"a refused status":   {accepted, answer(status, http.StatusBadRequest, "")},
		"a malformed status": {accepted, answer(status, http.StatusOK, `{"op":{}}`)},
		"a blocked build":    {accepted, answer(status, http.StatusOK, build("blocked"))},
	} {
		p.Set(rules...)
		_, errs[name] = helixgraph.Open(ctx, p.client, opts)
	}
	p.Set(
		once(proxytest.Rule{Match: query(create), Fault: proxytest.Reset()}),
		once(answer(create, http.StatusBadGateway, "")),
		once(answer(create, http.StatusConflict, "")),
		accepted,
		once(answer(status, http.StatusOK, build("running"))),
		answer(status, http.StatusOK, build("succeeded")),
	)
	_, retried := helixgraph.Open(ctx, p.client, opts)
	giveUp, cancel := context.WithCancel(ctx)
	defer cancel()
	p.Set(accepted, proxytest.Rule{Match: func(r *http.Request) bool {
		if !query(status)(r) {
			return false
		}
		cancel()
		return true
	}, Fault: proxytest.Hang()})
	_, building := helixgraph.Open(giveUp, p.client, opts)

	for name, err := range errs {
		if err == nil {
			t.Errorf("open with %s succeeded, want an error", name)
		}
	}
	if retried != nil {
		t.Errorf("open through a reset, a gateway error, a conflict and a running build = %v, want it active", retried)
	}
	if !errors.Is(building, context.Canceled) {
		t.Errorf("open whose context ends = %v, want the context's end", building)
	}
}

// helixProxy is a fault proxy in front of a Helix, and a client that goes
// through it.
type helixProxy struct {
	*proxytest.Proxy
	client *helix.Client
}

func proxyTo(t *testing.T, base string) helixProxy {
	t.Helper()
	target, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	p := proxytest.Start(t, target)
	client, err := helix.NewClient(p.URL())
	if err != nil {
		t.Fatal(err)
	}
	return helixProxy{Proxy: p, client: client}
}

// query matches the requests for the Helix query name, or every request for
// "*".
func query(name string) func(*http.Request) bool {
	return func(r *http.Request) bool {
		var req struct {
			QueryName string `json:"query_name"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		return name == "*" || req.QueryName == name
	}
}

// answer answers the requests for the query with status and body.
func answer(name string, status int, body string) proxytest.Rule {
	return proxytest.Rule{Match: query(name), Fault: proxytest.Answer(status, body)}
}

// options are the graph's options: vector indexes of storetest.Dimension
// and an edge index on each relation the contract searches. A nil change
// keeps them; change can add an Embedding.
func options() helixgraph.Options {
	return helixgraph.Options{
		Dimension:     storetest.Dimension,
		EdgeRelations: []string{storetest.EdgeSearchLabel, storetest.OtherEdgeSearchLabel},
	}
}
