// Package ledgertest is the contract every ledger.Store must meet. Run it
// from each backend's tests.
package ledgertest

import (
	"context"
	"encoding/json"
	"errors"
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
		"only the owner appends, and writes nothing otherwise":                   onlyTheOwnerAppends,
		"concurrent appends each get their own seqs":                             concurrentAppendsEachGetTheirOwnSeqs,
		"a state is the newest value of each row as of an entry":                 aStateIsTheNewestValueOfEachRowAsOfAnEntry,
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

// owner owns the sessions the contract creates.
const owner = "proc-a"

// create makes session id under root, owned by owner, with an empty log.
func create(t *testing.T, s ledger.Store, id, root session.ID) {
	t.Helper()
	if err := s.Create(t.Context(), ledger.Session{ID: id, Root: root, Created: created, Owner: owner}, nil); err != nil {
		t.Fatalf("create %s: %v", id, err)
	}
}

// add appends entries to id as its owner.
func add(t *testing.T, s ledger.Store, id session.ID, entries ...ledger.Entry) {
	t.Helper()
	if _, err := s.Append(t.Context(), id, owner, entries); err != nil {
		t.Fatalf("append to %s: %v", id, err)
	}
}

func entry(kind ledger.Kind, value string) ledger.Entry {
	return ledger.Entry{Kind: kind, Value: json.RawMessage(value), At: created}
}

func put(kind, key, value string) ledger.RowChange {
	return ledger.RowChange{Row: ledger.Row{Kind: kind, Key: key, Value: []byte(value)}}
}

func del(kind, key string) ledger.RowChange {
	return ledger.RowChange{Row: ledger.Row{Kind: kind, Key: key}, Delete: true}
}

func commit(changes ...ledger.RowChange) ledger.Entry {
	e := entry("commit", `{}`)
	e.Changes = changes
	return e
}

func rows(entries []ledger.Row) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.Kind + "/" + e.Key + "=" + string(e.Value)
	}
	return out
}

func aCreatedSessionHoldsItsOwnerAndItsFirstEntries(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	want := ledger.Session{ID: "child", Root: "root", Parent: "root", Created: created, Owner: owner}

	err := s.Create(ctx, want, []ledger.Entry{entry("suspend", `1`), commit(put("state", "k", "v"))})
	again := s.Create(ctx, want, []ledger.Entry{entry("wake", `2`)})
	got, getErr := s.Session(ctx, "child")
	log, readErr := s.Read(ctx, "child", 1, 9)
	rowsAt, stateErr := s.State(ctx, "child", 2)

	if err != nil || getErr != nil || readErr != nil || stateErr != nil {
		t.Fatalf("create %v, session %v, read %v, state %v", err, getErr, readErr, stateErr)
	}
	if !errors.Is(again, session.ErrExists) {
		t.Fatalf("second create %v; want ErrExists", again)
	}
	if got.ID != want.ID || got.Root != want.Root || got.Parent != want.Parent || !got.Created.Equal(created) {
		t.Fatalf("session %+v; want %+v", got, want)
	}
	if got.Tail != 2 || got.Owner != owner || len(log) != 2 || log[0].Kind != "suspend" {
		t.Fatalf("tail %d, owner %q, log %+v; want its two entries, owned by %s", got.Tail, got.Owner, log, owner)
	}
	if !slices.Equal(rows(rowsAt), []string{"state/k=v"}) {
		t.Fatalf("state %q; want the first commit's row", rows(rowsAt))
	}
}

func childrenAreTheSessionsUnderAParent(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "root", "root")
	for _, c := range []ledger.Session{
		{ID: "root/b", Parent: "root"},
		{ID: "root/a", Parent: "root"},
		{ID: "root/a/x", Parent: "root/a"},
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
	create(t, s, "s", "s")

	third := commit(put("message", "0", "hello"))
	third.Value = json.RawMessage(`{"n":3}`)
	firstTail, first := s.Append(ctx, "s", owner, []ledger.Entry{entry("wake", `{"n":1}`), entry("reply", `{"n":2}`)})
	secondTail, second := s.Append(ctx, "s", owner, []ledger.Entry{third})
	all, readErr := s.Read(ctx, "s", 0, 99)
	one, _ := s.Read(ctx, "s", 2, 2)
	past, _ := s.Read(ctx, "s", 4, 9)
	kinds, _ := s.Read(ctx, "s", 1, 99, "wake", "commit")
	sess, _ := s.Session(ctx, "s")

	if first != nil || second != nil || readErr != nil || firstTail != 2 || secondTail != 3 {
		t.Fatalf("appends to %d %v, %d %v; read %v; want tails 2 and 3", firstTail, first, secondTail, second, readErr)
	}
	want := []ledger.Entry{entry("wake", `{"n":1}`), entry("reply", `{"n":2}`), entry("commit", `{"n":3}`)}
	for i, e := range all {
		if e.Seq != session.Seq(i+1) || e.Kind != want[i].Kind || !e.At.Equal(created) || !jsonEqual(e.Value, want[i].Value) || e.Changes != nil {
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

func onlyTheOwnerAppends(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "s", "s")

	_, err := s.Append(ctx, "s", "proc-b", []ledger.Entry{commit(put("message", "0", "late"))})
	entries, _ := s.Read(ctx, "s", 1, 99)
	state, _ := s.State(ctx, "s", 99)

	if !errors.Is(err, ledger.ErrFenced) || len(entries) != 0 || len(state) != 0 {
		t.Fatalf("append by another process %v, then %d entries and state %q; want ErrFenced and nothing written", err, len(entries), rows(state))
	}
}

func concurrentAppendsEachGetTheirOwnSeqs(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "s", "s")
	const writers = 32
	tails := make([]session.Seq, writers)
	errs := make([]error, writers)

	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			tails[i], errs[i] = s.Append(ctx, "s", owner, []ledger.Entry{entry("reply", `{}`), entry("reply", `{}`)})
		})
	}
	wg.Wait()
	all, readErr := s.Read(ctx, "s", 1, 999)

	slices.Sort(tails)
	for i, tail := range tails {
		if errs[i] != nil || tail != session.Seq(2*(i+1)) {
			t.Fatalf("appends ended at %v (%v); want each two entries past the last", tails, errors.Join(errs...))
		}
	}
	if readErr != nil || len(all) != 2*writers || all[len(all)-1].Seq != 2*writers {
		t.Fatalf("read %d entries %v; want %d numbered without gaps", len(all), readErr, 2*writers)
	}
}

func aStateIsTheNewestValueOfEachRowAsOfAnEntry(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "s", "s")
	log := []ledger.Entry{
		commit(put("message", "0", "hello")),
		entry("reply", `{}`),
		commit(put("message", "1", "a reply"), put("state", "k", "1")),
		commit(put("message", "1", "an edited reply"), put("plan", "", "1. look"), del("state", "k")),
		commit(put("message", "0", "a summary"), del("message", "1"), put("state", "k", "hello")),
	}
	add(t, s, "s", log...)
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
		got, err := s.State(ctx, "s", at)

		if err != nil || !slices.Equal(rows(got), rowsAt) {
			t.Errorf("state as of entry %d is %q (%v); want %q", at, rows(got), err, rowsAt)
		}
	}
}

func ownedListsTheSessionsOfAnAddress(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "b", "b")
	create(t, s, "a", "a")
	if err := s.Create(ctx, ledger.Session{ID: "other", Root: "other", Created: created, Owner: "proc-b"}, nil); err != nil {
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
	create(t, s, "child", "root")
	create(t, s, "other", "other")
	add(t, s, "child", commit(put("message", "0", "shared")))
	add(t, s, "other", commit(put("message", "0", "shared")))

	err := s.Delete(ctx, "root")
	again := s.Delete(ctx, "root")
	_, rootErr := s.Session(ctx, "root")
	_, childErr := s.State(ctx, "child", 99)
	kept, keptErr := s.State(ctx, "other", 99)

	if err != nil || again != nil {
		t.Fatalf("delete %v, again %v", err, again)
	}
	if !errors.Is(rootErr, session.ErrNotFound) || !errors.Is(childErr, session.ErrNotFound) {
		t.Fatalf("root %v, child %v; want the tree gone", rootErr, childErr)
	}
	if keptErr != nil || !slices.Equal(rows(kept), []string{"message/0=shared"}) {
		t.Fatalf("the other tree's state %q (%v); want it untouched", rows(kept), keptErr)
	}
}

func anUnknownSessionIsNotFound(t *testing.T, s ledger.Store) {
	ctx := context.Background()

	_, getErr := s.Session(ctx, "nope")
	_, appendErr := s.Append(ctx, "nope", owner, []ledger.Entry{entry("wake", `{}`)})
	_, readErr := s.Read(ctx, "nope", 1, 9)
	_, stateErr := s.State(ctx, "nope", 9)

	for name, err := range map[string]error{"session": getErr, "append": appendErr, "read": readErr, "state": stateErr} {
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
