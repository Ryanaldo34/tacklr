package brain_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/brain"
)

// TestSearch_aSessionsMessagesJoinOnlyAnUnfilteredSearch: an engine search
// in a session finds its messages next to the records; a kind or title
// filter keeps only the records it names.
func TestSearch_aSessionsMessagesJoinOnlyAnUnfilteredSearch(t *testing.T) {
	t.Parallel()
	eng, err := brain.NewEngine(brain.NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	ns := tenant(t)
	scope := brain.Scope{Namespace: ns, SessionID: "s1"}
	fact := save(t, eng, brain.Scope{Namespace: ns}, brain.Object{Kind: "Fact", Title: "fact", Content: "marker"})
	if _, err := eng.SaveSessionMessages(t.Context(), ns, "s1", "k", []brain.SessionMessage{{Role: "tool", SearchText: "marker"}}); err != nil {
		t.Fatal(err)
	}
	kinds := func(req brain.SearchRequest) []string {
		page, err := eng.Search(t.Context(), scope, req)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for o := range page.Results.Objects() {
			out = append(out, o.Kind)
		}
		slices.Sort(out)
		return out
	}

	merged := kinds(brain.SearchRequest{Query: "marker"})
	byKind := kinds(brain.SearchRequest{Query: "marker", Filters: brain.Filter{Kind: brain.StringMatch{Eq: "Fact"}}})
	byTitle := kinds(brain.SearchRequest{Query: "marker", Filters: brain.Filter{Title: brain.StringMatch{Eq: fact.Title}}})

	if !slices.Equal(merged, []string{"Fact", brain.KindSessionMessage}) {
		t.Errorf("search the session = %v, want the fact and the message", merged)
	}
	if !slices.Equal(byKind, []string{"Fact"}) || !slices.Equal(byTitle, []string{"Fact"}) {
		t.Errorf("by kind = %v, by title = %v, want the fact alone", byKind, byTitle)
	}
}

// TestEngine_sessionWritesNeedASessionAKeyAndAJSONWindow: a session save
// without a session, a key or messages, or with a body that is not JSON, and
// deleting a blank session, are invalid.
func TestEngine_sessionWritesNeedASessionAKeyAndAJSONWindow(t *testing.T) {
	t.Parallel()
	eng, err := brain.NewEngine(brain.NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	ns := tenant(t)
	msg := []brain.SessionMessage{{Role: "user", Body: []byte(`{"role":"user"}`)}}
	save := func(sessionID, key string, messages []brain.SessionMessage) error {
		_, err := eng.SaveSessionMessages(t.Context(), ns, sessionID, key, messages)
		return err
	}

	errs := map[string]error{
		"no session":             save(" ", "k", msg),
		"no key":                 save("s1", " ", msg),
		"no messages":            save("s1", "k", nil),
		"a malformed body":       save("s1", "k", append(msg, brain.SessionMessage{Role: "user", Body: []byte(`{not json`)})),
		"delete a blank session": eng.DeleteSessionMessages(t.Context(), ns, " "),
	}

	for name, err := range errs {
		if !errors.Is(err, brain.ErrInvalid) {
			t.Errorf("%s = %v, want ErrInvalid", name, err)
		}
	}
}
