// Package ledgertest is the contract every ledger.Store must meet. Run it
// from each backend's tests.
package ledgertest

import (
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
		"a batch writes every session it names, or none when one is missing":     aBatchWritesEverySessionItNamesOrNone,
		"a create in a batch that collides fails the whole batch":                aCreateThatCollidesFailsTheWholeBatch,
		"appends number entries from the tail, and a read takes the kinds asked": appendsNumberEntriesFromTheTail,
		"concurrent appends each get their own seqs":                             concurrentAppendsEachGetTheirOwnSeqs,
		"a state is the newest value of each row as of an entry":                 aStateIsTheNewestValueOfEachRowAsOfAnEntry,
		"a later change to a row in one entry wins":                              aLaterChangeToARowInOneEntryWins,
		"owned lists the live sessions of an address":                            ownedListsTheLiveSessionsOfAnAddress,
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
	if _, err := s.Append(t.Context(), newSession(ledger.Session{ID: id, Root: root, Created: created, Owner: owner})); err != nil {
		t.Fatalf("create %s: %v", id, err)
	}
}

// newSession is a write that creates rec with entries as its log.
func newSession(rec ledger.Session, entries ...ledger.Entry) ledger.Write {
	return ledger.Write{ID: rec.ID, Create: &rec, Entries: entries}
}

// to is a write of entries to session id.
func to(id session.ID, entries ...ledger.Entry) ledger.Write {
	return ledger.Write{ID: id, Entries: entries}
}

// add appends entries to id as its owner.
func add(t *testing.T, s ledger.Store, id session.ID, entries ...ledger.Entry) {
	t.Helper()
	if _, err := s.Append(t.Context(), to(id, entries...)); err != nil {
		t.Fatalf("append to %s: %v", id, err)
	}
}

func entry(kind ledger.Kind, value string) ledger.Entry {
	return ledger.Entry{Kind: kind, Value: json.RawMessage(value), At: created}
}

func put(kind, key, value string) session.RowChange {
	return session.RowChange{Row: session.Row{Kind: kind, Key: key, Value: []byte(value)}}
}

func del(kind, key string) session.RowChange {
	return session.RowChange{Row: session.Row{Kind: kind, Key: key}, Delete: true}
}

func commit(changes ...session.RowChange) ledger.Entry {
	e := entry("commit", `{}`)
	e.Changes = changes
	return e
}

func rows(entries []session.Row) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.Kind + "/" + e.Key + "=" + string(e.Value)
	}
	return out
}

func aCreatedSessionHoldsItsOwnerAndItsFirstEntries(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	want := ledger.Session{ID: "child", Root: "root", Parent: "root", Created: created, Owner: owner}

	_, err := s.Append(ctx, newSession(want, entry("suspend", `1`), commit(put("state", "k", "v"))))
	got, getErr := s.Session(ctx, "child")
	log, readErr := s.Read(ctx, "child", 1, 9)
	rowsAt, stateErr := s.State(ctx, "child", 2)

	if err != nil || getErr != nil || readErr != nil || stateErr != nil {
		t.Fatalf("create %v, session %v, read %v, state %v", err, getErr, readErr, stateErr)
	}
	if got.ID != want.ID || got.Root != want.Root || got.Parent != want.Parent || !got.Created.Equal(created) || got.Ended {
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
		if _, err := s.Append(ctx, newSession(c)); err != nil {
			t.Fatal(err)
		}
	}

	children, err := s.Children(ctx, "root")
	none, noneErr := s.Children(ctx, "nope")

	if err != nil || noneErr != nil || !slices.Equal(children, []session.ID{"root/a", "root/b"}) || len(none) != 0 {
		t.Fatalf("children %v (%v), of an unknown session %v (%v); want root/a and root/b, then none", children, err, none, noneErr)
	}
}

func aBatchWritesEverySessionItNamesOrNone(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "a", "a")
	child := ledger.Session{ID: "a/c", Root: "a", Parent: "a", Created: created, Owner: owner}

	tails, err := s.Append(ctx, to("a", entry("step", `{}`)), newSession(child, entry("step", `{}`), entry("wake", `{}`)), to("a/c", entry("wake", `{}`)))
	_, missing := s.Append(ctx, to("a", entry("step", `{}`)), newSession(ledger.Session{ID: "a/d", Root: "a", Created: created}), to("nope", entry("wake", `{}`)))
	a, _ := s.Session(ctx, "a")
	c, _ := s.Session(ctx, "a/c")
	_, d := s.Session(ctx, "a/d")

	if err != nil || !slices.Equal(tails, []session.Seq{1, 2, 3}) || c.Parent != "a" {
		t.Fatalf("batch %v (%v), child %+v; want tails 1, 2 and 3, and the child created under a", tails, err, c)
	}
	if !errors.Is(missing, session.ErrNotFound) || a.Tail != 1 || c.Tail != 3 || !errors.Is(d, session.ErrNotFound) {
		t.Fatalf("a batch to a missing session %v, then a at %d, a/c at %d, a/d %v; want not found, and nothing of it written", missing, a.Tail, c.Tail, d)
	}
}

func aCreateThatCollidesFailsTheWholeBatch(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "a", "a")
	create(t, s, "b", "b")

	_, taken := s.Append(ctx, to("a", entry("step", `{}`)), newSession(ledger.Session{ID: "b", Root: "b", Created: created}, entry("wake", `{}`)))
	_, twice := s.Append(ctx, newSession(ledger.Session{ID: "n", Root: "n", Created: created}), newSession(ledger.Session{ID: "n", Root: "n", Created: created}))
	a, _ := s.Session(ctx, "a")
	b, _ := s.Session(ctx, "b")
	_, n := s.Session(ctx, "n")

	if !errors.Is(taken, session.ErrExists) || !errors.Is(twice, session.ErrExists) {
		t.Fatalf("a batch creating a taken id %v, one creating an id twice %v; want ErrExists", taken, twice)
	}
	if a.Tail != 0 || b.Tail != 0 || !errors.Is(n, session.ErrNotFound) {
		t.Fatalf("a at %d, b at %d, n %v; want nothing of either batch written", a.Tail, b.Tail, n)
	}
}

func appendsNumberEntriesFromTheTail(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "s", "s")

	third := commit(put("message", "0", "hello"))
	third.Value = json.RawMessage(`{"n":3}`)
	firstTail, first := s.Append(ctx, to("s", entry("wake", `{"n":1}`), entry("reply", `{"n":2}`)))
	secondTail, second := s.Append(ctx, to("s", third))
	all, readErr := s.Read(ctx, "s", 0, 99)
	one, _ := s.Read(ctx, "s", 2, 2)
	past, _ := s.Read(ctx, "s", 4, 9)
	kinds, _ := s.Read(ctx, "s", 1, 99, "wake", "commit")
	sess, _ := s.Session(ctx, "s")

	if first != nil || second != nil || readErr != nil || !slices.Equal(firstTail, []session.Seq{2}) || !slices.Equal(secondTail, []session.Seq{3}) {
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

func concurrentAppendsEachGetTheirOwnSeqs(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "s", "s")
	const writers = 32
	tails := make([][]session.Seq, writers)
	errs := make([]error, writers)

	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			tails[i], errs[i] = s.Append(ctx, to("s", entry("reply", `{}`), entry("reply", `{}`)))
		})
	}
	wg.Wait()
	all, readErr := s.Read(ctx, "s", 1, 999)

	ends := make([]session.Seq, 0, writers)
	for _, tail := range tails {
		ends = append(ends, tail...)
	}
	slices.Sort(ends)
	for i, tail := range ends {
		if errs[i] != nil || tail != session.Seq(2*(i+1)) {
			t.Fatalf("appends ended at %v (%v); want each two entries past the last", ends, errors.Join(errs...))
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
	add(t, s, "s", log[:4]...)
	add(t, s, "s", log[4:]...)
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
	kinds, err := s.State(ctx, "s", 3, "state", "plan")
	if err != nil || !slices.Equal(rows(kinds), []string{"state/k=1"}) {
		t.Errorf("state of two kinds as of entry 3 is %q (%v); want only the state row", rows(kinds), err)
	}
}

func aLaterChangeToARowInOneEntryWins(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "s", "s")

	add(t, s, "s", commit(put("state", "k", "1"), put("state", "k", "2"), put("state", "gone", "1"), del("state", "gone")))
	got, err := s.State(ctx, "s", 1)

	if err != nil || !slices.Equal(rows(got), []string{"state/k=2"}) {
		t.Fatalf("state %q (%v); want each row's last change", rows(got), err)
	}
}

func ownedListsTheLiveSessionsOfAnAddress(t *testing.T, s ledger.Store) {
	ctx := t.Context()
	create(t, s, "b", "b")
	create(t, s, "a", "a")
	create(t, s, "ended", "ended")
	if _, err := s.Append(ctx, newSession(ledger.Session{ID: "other", Root: "other", Created: created, Owner: "proc-b"})); err != nil {
		t.Fatal(err)
	}
	end := to("ended", entry("step", `{}`))
	end.End = true
	if _, err := s.Append(ctx, end); err != nil {
		t.Fatal(err)
	}

	got, err := s.Owned(ctx, "proc-a")
	none, noneErr := s.Owned(ctx, "proc-c")
	ended, endedErr := s.Session(ctx, "ended")

	if err != nil || noneErr != nil || endedErr != nil {
		t.Fatalf("owned %v, %v, session %v", err, noneErr, endedErr)
	}
	if !slices.Equal(got, []session.ID{"a", "b"}) || len(none) != 0 || !ended.Ended {
		t.Fatalf("proc-a owns %v, proc-c %v, ended %+v; want [a b], none, and the ended session ended", got, none, ended)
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
	ctx := t.Context()

	_, getErr := s.Session(ctx, "nope")
	_, appendErr := s.Append(ctx, to("nope", entry("wake", `{}`)))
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
