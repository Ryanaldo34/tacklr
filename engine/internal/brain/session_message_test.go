package brain_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/engine/internal/brain/storetest"
)

// TestSearch_aSessionsMessagesJoinOnlyAnUnfilteredSearch: an engine search
// in a session finds its messages next to the records; a kind or title
// filter keeps only the records it names.
func TestSearch_aSessionsMessagesJoinOnlyAnUnfilteredSearch(t *testing.T) {
	t.Parallel()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.Config{})
	if err != nil {
		t.Fatal(err)
	}
	ns := tenant(t)
	scope := storetest.Scope(t, ns)
	scope.SessionID = "s1"
	fact := save(t, eng, storetest.Scope(t, ns), brain.Object{Kind: "Fact", Title: "fact", Content: "marker"})
	if err := eng.SaveSessionMessages(t.Context(), storetest.Scope(t, ns), "s1", uuid.New(), []brain.SessionMessage{{ID: uuid.New(), Role: "tool", SearchText: "marker"}}); err != nil {
		t.Fatal(err)
	}
	kinds := func(req brain.SearchRequest) []string {
		page, _, err := eng.Search(t.Context(), scope, req)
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

// TestEngine_sessionWritesNeedASessionAndAKey: a session save without a
// session or a key is invalid.
func TestEngine_sessionWritesNeedASessionAndAKey(t *testing.T) {
	t.Parallel()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.Config{})
	if err != nil {
		t.Fatal(err)
	}
	ns := tenant(t)
	msg := []brain.SessionMessage{{ID: uuid.New(), Role: "user", Body: []byte(`{"role":"user"}`)}}
	save := func(sessionID string, key uuid.UUID, messages []brain.SessionMessage) error {
		return eng.SaveSessionMessages(t.Context(), storetest.Scope(t, ns), sessionID, key, messages)
	}

	errs := map[string]error{
		"no session": save("", uuid.New(), msg),
		"no key":     save("s1", uuid.Nil, msg),
	}

	for name, err := range errs {
		if !errors.Is(err, brain.ErrInvalid) {
			t.Errorf("%s = %v, want ErrInvalid", name, err)
		}
	}
}
