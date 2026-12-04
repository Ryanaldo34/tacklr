// Package ledgertest is the contract every ledger.Store must meet. Run it
// from each backend's tests.
package ledgertest

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/session"
)

// Run runs the contract. open returns an empty Store for one test.
func Run(t *testing.T, open func(t *testing.T) ledger.Store) {
	tests := map[string]func(*testing.T, ledger.Store){
		"a created session holds its owner and its first entries":                aCreatedSessionHoldsItsOwnerAndItsFirstEntries,
		"children are the sessions under a parent":                               childrenAreTheSessionsUnderAParent,
		"appends number entries from the tail, and a read takes the kinds asked": appendsNumberEntriesFromTheTail,
		"an append at a stale tail conflicts and writes nothing":                 anAppendAtAStaleTailConflictsAndWritesNothing,
		"a newer owner fences the older one":                                     aNewerOwnerFencesTheOlderOne,
		"concurrent appends at one tail have one winner":                         concurrentAppendsAtOneTailHaveOneWinner,
		"last is the newest entry of a kind, and from reads on from it":          lastIsTheNewestEntryOfAKind,
		"a checkpoint is the newest value of each row as of an entry":            aCheckpointIsTheNewestValueOfEachRowAsOfAnEntry,
		"owned lists the sessions of an address":                                 ownedListsTheSessionsOfAnAddress,
		"delete removes the whole tree":                                          deleteRemovesTheWholeTree,
		"an unknown session is not found":                                        anUnknownSessionIsNotFound,
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(t, open(t))
		})
	}
}

// created is a Created time every backend keeps exactly.
var created = time.Date(2026, 12, 4, 9, 30, 0, 123456000, time.UTC)

// create makes session id under root, owned by proc-a, with an empty log,
// and returns its token.
func create(t *testing.T, s ledger.Store, id, root session.ID) ledger.Token {
	t.Helper()
	if err := s.Create(t.Context(), ledger.Session{ID: id, Root: root, Created: created, Owner: ledger.Owner{Addr: "proc-a"}}, nil); err != nil {
		t.Fatalf("create %s: %v", id, err)
	}
	return 1
}

func entry(kind ledger.Kind, value string) ledger.Entry {
	return ledger.Entry{Kind: kind, Value: json.RawMessage(value), Agent: ledger.HashOf([]byte("agent")), At: created}
}

func put(kind, key, value string) session.CheckpointChange {
	return session.CheckpointChange{CheckpointEntry: session.CheckpointEntry{Kind: kind, Key: key, Value: []byte(value)}}
}

func del(kind, key string) session.CheckpointChange {
	return session.CheckpointChange{CheckpointEntry: session.CheckpointEntry{Kind: kind, Key: key}, Delete: true}
}

func commit(changes ...session.CheckpointChange) ledger.Entry {
	e := entry(ledger.KindCommit, `{}`)
	e.Changes = changes
	return e
}

func rows(entries []session.CheckpointEntry) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.Kind + "/" + e.Key + "=" + string(e.Value)
	}
	return out
}

func aCreatedSessionHoldsItsOwnerAndItsFirstEntries(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	want := ledger.Session{ID: "child", Root: "root", Agent: ledger.HashOf([]byte("agent")), Created: created, Owner: ledger.Owner{Addr: "proc-a"}, Identity: session.Identity{
		Specialist: "researcher", Worker: "indexer", Parent: "root", Task: true,
		Mounts: []session.MountRecipe{{Provider: "github", Alias: "repo", Params: map[string]string{"repo": "tacklr"}, SourceIDs: []string{"src-1"}, Writable: true}},
	}}

	err := s.Create(ctx, want, []ledger.Entry{entry("suspend", `1`), commit(put("state", "k", "v"))})
	again := s.Create(ctx, want, []ledger.Entry{entry("wake", `2`)})
	got, getErr := s.Session(ctx, "child")
	log, readErr := s.Read(ctx, "child", 1, 9)
	rowsAt, checkpointErr := s.Checkpoint(ctx, "child", 2)

	if err != nil || getErr != nil || readErr != nil || checkpointErr != nil {
		t.Fatalf("create %v, session %v, read %v, checkpoint %v", err, getErr, readErr, checkpointErr)
	}
	if !errors.Is(again, session.ErrExists) {
		t.Fatalf("second create %v; want ErrExists", again)
	}
	if got.ID != want.ID || got.Root != want.Root || got.Agent != want.Agent || !got.Created.Equal(created) || !reflect.DeepEqual(got.Identity, want.Identity) {
		t.Fatalf("session %+v; want %+v", got, want)
	}
	if got.Tail != 2 || got.Owner != (ledger.Owner{Addr: "proc-a", Token: 1}) || len(log) != 2 || log[0].Kind != "suspend" {
		t.Fatalf("tail %d, owner %+v, log %+v; want its two entries, owned by proc-a with token 1", got.Tail, got.Owner, log)
	}
	if !slices.Equal(rows(rowsAt), []string{"state/k=v"}) {
		t.Fatalf("checkpoint %q; want the first commit's row", rows(rowsAt))
	}
}

func childrenAreTheSessionsUnderAParent(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "root", "root")
	for _, c := range []ledger.Session{
		{ID: "root/b", Identity: session.Identity{Parent: "root"}},
		{ID: "root/a", Identity: session.Identity{Parent: "root"}},
		{ID: "root/a/x", Identity: session.Identity{Parent: "root/a"}},
	} {
		c.Root, c.Created = "root", created
		if err := s.Create(ctx, c, nil); err != nil {
			t.Fatal(err)
		}
	}

	children, err := s.Children(ctx, "root")
	none, noneErr := s.Children(ctx, "nope")

	if err != nil || noneErr != nil || !slices.Equal(children, []session.ID{"root/a", "root/b"}) || len(none) != 0 {
		t.Fatalf("children %v (%v), of an unknown session %v (%v); want root/a and root/b, then none", children, err, none, noneErr)
	}
}

func appendsNumberEntriesFromTheTail(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	tok := create(t, s, "s", "s")

	third := commit(put("message", "0", "hello"))
	third.Value = json.RawMessage(`{"n":3}`)
	first := s.Append(ctx, "s", tok, 0, []ledger.Entry{entry("wake", `{"n":1}`), entry("reply", `{"n":2}`)})
	second := s.Append(ctx, "s", tok, 2, []ledger.Entry{third})
	all, readErr := s.Read(ctx, "s", 0, 99)
	one, _ := s.Read(ctx, "s", 2, 2)
	past, _ := s.Read(ctx, "s", 4, 9)
	kinds, _ := s.Read(ctx, "s", 1, 99, "wake", ledger.KindCommit)
	sess, _ := s.Session(ctx, "s")

	if first != nil || second != nil || readErr != nil {
		t.Fatalf("appends %v, %v; read %v", first, second, readErr)
	}
	want := []ledger.Entry{entry("wake", `{"n":1}`), entry("reply", `{"n":2}`), entry("commit", `{"n":3}`)}
	for i, e := range all {
		if e.Seq != session.Seq(i+1) || e.Kind != want[i].Kind || e.Agent != want[i].Agent || !e.At.Equal(created) || !jsonEqual(e.Value, want[i].Value) || e.Changes != nil {
			t.Fatalf("entry %d is %+v; want %+v", i+1, e, want[i])
		}
	}
	if len(all) != 3 || len(one) != 1 || one[0].Seq != 2 || len(past) != 0 || sess.Tail != 3 {
		t.Fatalf("read %d entries, entry 2 %v, %d past the tail, tail %d; want 3, seq 2, none, 3", len(all), one, len(past), sess.Tail)
	}
	if len(kinds) != 2 || kinds[0].Seq != 1 || kinds[1].Seq != 3 {
		t.Fatalf("read of two kinds %+v; want entries 1 and 3", kinds)
	}
}

func anAppendAtAStaleTailConflictsAndWritesNothing(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	tok := create(t, s, "s", "s")
	if err := s.Append(ctx, "s", tok, 0, []ledger.Entry{entry("wake", `{}`)}); err != nil {
		t.Fatal(err)
	}

	err := s.Append(ctx, "s", tok, 0, []ledger.Entry{commit(put("message", "0", "late"))})
	entries, _ := s.Read(ctx, "s", 1, 99)
	checkpoint, _ := s.Checkpoint(ctx, "s", 99)

	if !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("append at a stale tail %v; want ErrConflict", err)
	}
	if len(entries) != 1 || len(checkpoint) != 0 {
		t.Fatalf("%d entries and checkpoint %q after the conflict; want the one entry and no rows", len(entries), rows(checkpoint))
	}
}

func aNewerOwnerFencesTheOlderOne(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	old := create(t, s, "s", "s")
	newer, err := s.Acquire(ctx, "s", "proc-b", old)
	if err != nil {
		t.Fatal(err)
	}

	appendErr := s.Append(ctx, "s", old, 0, []ledger.Entry{entry("wake", `{}`)})
	_, acquireErr := s.Acquire(ctx, "s", "proc-a", old)
	sess, _ := s.Session(ctx, "s")

	if !errors.Is(appendErr, ledger.ErrFenced) || !errors.Is(acquireErr, ledger.ErrFenced) {
		t.Fatalf("append %v, acquire %v with the old token; want ErrFenced", appendErr, acquireErr)
	}
	if newer != old+1 || sess.Owner != (ledger.Owner{Addr: "proc-b", Token: newer}) || sess.Tail != 0 {
		t.Fatalf("token %d, owner %+v, tail %d; want %d, proc-b, an empty log", newer, sess.Owner, sess.Tail, old+1)
	}
}

func concurrentAppendsAtOneTailHaveOneWinner(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	tok := create(t, s, "s", "s")
	const writers = 32
	errs := make([]error, writers)

	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			errs[i] = s.Append(ctx, "s", tok, 0, []ledger.Entry{entry("reply", `{}`)})
		})
	}
	wg.Wait()
	sess, _ := s.Session(ctx, "s")

	won := 0
	for _, err := range errs {
		switch {
		case err == nil:
			won++
		case !errors.Is(err, ledger.ErrConflict):
			t.Fatalf("a losing append %v; want ErrConflict", err)
		}
	}
	if won != 1 || sess.Tail != 1 {
		t.Fatalf("%d appends won, tail %d; want 1 and 1", won, sess.Tail)
	}
}

func lastIsTheNewestEntryOfAKind(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	tok := create(t, s, "s", "s")
	if err := s.Append(ctx, "s", tok, 0, []ledger.Entry{entry("suspend", `1`), entry("wake", `2`), entry("suspend", `3`), entry("reply", `4`)}); err != nil {
		t.Fatal(err)
	}

	last, err := s.Last(ctx, "s", "suspend")
	none, noneErr := s.Last(ctx, "s", "commit")
	from, fromErr := s.From(ctx, "s", "suspend")
	all, allErr := s.From(ctx, "s", "commit")

	if err != nil || noneErr != nil || fromErr != nil || allErr != nil {
		t.Fatalf("last %v, %v; from %v, %v", err, noneErr, fromErr, allErr)
	}
	if last.Seq != 3 || !jsonEqual(last.Value, json.RawMessage(`3`)) || none.Seq != 0 {
		t.Fatalf("last suspend %+v, last commit %+v; want entry 3 and none", last, none)
	}
	if len(from) != 2 || from[0].Seq != 3 || !jsonEqual(from[1].Value, json.RawMessage(`4`)) || len(all) != 4 {
		t.Fatalf("from the last suspend %+v, from a kind it has none of %d entries; want entries 3 and 4, then all 4", from, len(all))
	}
}

func aCheckpointIsTheNewestValueOfEachRowAsOfAnEntry(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	tok := create(t, s, "s", "s")
	log := []ledger.Entry{
		commit(put("message", "0", "hello")),
		entry("reply", `{}`),
		commit(put("message", "1", "a reply"), put("state", "k", "1")),
		commit(put("message", "1", "an edited reply"), put("plan", "", "1. look"), del("state", "k")),
		commit(put("message", "0", "a summary"), del("message", "1"), put("state", "k", "hello")),
	}
	if err := s.Append(ctx, "s", tok, 0, log); err != nil {
		t.Fatal(err)
	}
	want := map[session.Seq][]string{
		0:  nil,
		1:  {"message/0=hello"},
		2:  {"message/0=hello"},
		3:  {"message/0=hello", "message/1=a reply", "state/k=1"},
		4:  {"message/0=hello", "message/1=an edited reply", "plan/=1. look"},
		5:  {"message/0=a summary", "plan/=1. look", "state/k=hello"},
		99: {"message/0=a summary", "plan/=1. look", "state/k=hello"},
	}

	for at, rowsAt := range want {
		got, err := s.Checkpoint(ctx, "s", at)

		if err != nil || !slices.Equal(rows(got), rowsAt) {
			t.Errorf("checkpoint as of entry %d is %q (%v); want %q", at, rows(got), err, rowsAt)
		}
	}
}

func ownedListsTheSessionsOfAnAddress(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "b", "b")
	create(t, s, "a", "a")
	tok := create(t, s, "moved", "moved")
	if _, err := s.Acquire(ctx, "moved", "proc-b", tok); err != nil {
		t.Fatal(err)
	}

	got, err := s.Owned(ctx, "proc-a")
	none, noneErr := s.Owned(ctx, "proc-c")

	if err != nil || noneErr != nil {
		t.Fatalf("owned %v, %v", err, noneErr)
	}
	if !slices.Equal(got, []session.ID{"a", "b"}) || len(none) != 0 {
		t.Fatalf("proc-a owns %v, proc-c %v; want [a b] and none", got, none)
	}
}

func deleteRemovesTheWholeTree(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "root", "root")
	childTok := create(t, s, "child", "root")
	otherTok := create(t, s, "other", "other")
	if err := s.Append(ctx, "child", childTok, 0, []ledger.Entry{commit(put("message", "0", "shared"))}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ctx, "other", otherTok, 0, []ledger.Entry{commit(put("message", "0", "shared"))}); err != nil {
		t.Fatal(err)
	}

	err := s.Delete(ctx, "root")
	again := s.Delete(ctx, "root")
	_, rootErr := s.Session(ctx, "root")
	_, childErr := s.Checkpoint(ctx, "child", 99)
	kept, keptErr := s.Checkpoint(ctx, "other", 99)

	if err != nil || again != nil {
		t.Fatalf("delete %v, again %v", err, again)
	}
	if !errors.Is(rootErr, session.ErrNotFound) || !errors.Is(childErr, session.ErrNotFound) {
		t.Fatalf("root %v, child %v; want the tree gone", rootErr, childErr)
	}
	if keptErr != nil || !slices.Equal(rows(kept), []string{"message/0=shared"}) {
		t.Fatalf("the other tree's checkpoint %q (%v); want it untouched", rows(kept), keptErr)
	}
}

func anUnknownSessionIsNotFound(t *testing.T, s ledger.Store) {
	ctx := context.Background()

	_, getErr := s.Session(ctx, "nope")
	appendErr := s.Append(ctx, "nope", 0, 0, []ledger.Entry{entry("wake", `{}`)})
	_, readErr := s.Read(ctx, "nope", 1, 9)
	_, lastErr := s.Last(ctx, "nope", "wake")
	_, fromErr := s.From(ctx, "nope", "wake")
	_, acquireErr := s.Acquire(ctx, "nope", "proc-a", 0)
	_, checkpointErr := s.Checkpoint(ctx, "nope", 9)

	for name, err := range map[string]error{"session": getErr, "append": appendErr, "read": readErr, "last": lastErr, "from": fromErr, "acquire": acquireErr, "checkpoint": checkpointErr} {
		if !errors.Is(err, session.ErrNotFound) {
			t.Errorf("%s of an unknown session %v; want ErrNotFound", name, err)
		}
	}
}

// jsonEqual compares JSON by value: a backend may store it re-encoded.
func jsonEqual(a, b json.RawMessage) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && jsonText(x) == jsonText(y)
}

func jsonText(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
