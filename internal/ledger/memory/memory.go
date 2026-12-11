// Package memory is a ledger.Store in process memory: the ledger of a
// single process that needs no durability, and of tests.
package memory

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"maps"
	"slices"
	"sync"

	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/session"
)

// Store is a ledger.Store in memory. Its zero value is not usable; use New.
type Store struct {
	// Fault, when set before the Store is first used, is asked first by
	// each call, with the call's method name, the session it names (none
	// for Append, Owned and Unpublished) and an Append's writes: the error
	// it returns fails the call, which changes nothing.
	Fault func(method string, id session.ID, writes []ledger.Write) error

	mu       sync.Mutex
	sessions map[session.ID]*record
	// values are each tree's row values by hash.
	values map[session.ID]map[hash][]byte
}

type record struct {
	session ledger.Session
	entries []ledger.Entry
	// rows are the State's row versions in Seq order; a deleted row's
	// version has a zero hash.
	rows []version
}

type version struct {
	seq  session.Seq
	row  row
	hash hash
}

// hash is the SHA-256 of a row value, which a tree stores once.
type hash = [sha256.Size]byte

// row names one row of a State.
type row struct{ kind, key string }

// fault is the error Fault gives the call of method, if any.
func (s *Store) fault(method string, id session.ID, writes []ledger.Write) error {
	if s.Fault == nil {
		return nil
	}
	return s.Fault(method, id, writes)
}

// New returns an empty Store.
func New() *Store {
	return &Store{sessions: map[session.ID]*record{}, values: map[session.ID]map[hash][]byte{}}
}

func (s *Store) Session(_ context.Context, id session.ID) (ledger.Session, error) {
	if err := s.fault("Session", id, nil); err != nil {
		return ledger.Session{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.sessions[id]
	if !ok {
		return ledger.Session{}, session.ErrNotFound
	}
	return r.session, nil
}

func (s *Store) Append(_ context.Context, writes ...ledger.Write) ([]session.Seq, error) {
	if err := s.fault("Append", "", writes); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, w := range writes {
		switch _, ok := s.sessions[w.ID]; {
		case w.Create != nil && ok:
			return nil, session.ErrExists
		case w.Create == nil && !ok:
			return nil, session.ErrNotFound
		}
	}
	tails := make([]session.Seq, len(writes))
	for i, w := range writes {
		r := s.sessions[w.ID]
		if w.Create != nil {
			sess := *w.Create
			sess.ID, sess.Tail, sess.Ended, sess.Published = w.ID, 0, false, 0
			r = &record{session: sess}
			s.sessions[sess.ID] = r
		}
		s.add(r, w.Entries)
		r.session.Ended = r.session.Ended || w.End
		tails[i] = r.session.Tail
	}
	return tails, nil
}

// add appends entries to r's log and their rows to its State. Call it with s.mu held.
func (s *Store) add(r *record, entries []ledger.Entry) {
	values := s.values[r.session.Root]
	if values == nil {
		values = map[hash][]byte{}
		s.values[r.session.Root] = values
	}
	for _, e := range entries {
		r.session.Tail++
		for _, c := range e.Changes {
			v := version{seq: r.session.Tail, row: row{c.Kind, c.Key}}
			if !c.Delete {
				v.hash = sha256.Sum256(c.Value)
				if _, ok := values[v.hash]; !ok {
					values[v.hash] = bytes.Clone(c.Value)
				}
			}
			r.rows = append(r.rows, v)
		}
		e.Seq, e.Value, e.Changes = r.session.Tail, bytes.Clone(e.Value), nil
		r.entries = append(r.entries, e)
	}
}

func (s *Store) Read(_ context.Context, id session.ID, from, to session.Seq, kinds ...ledger.Kind) ([]ledger.Entry, error) {
	if err := s.fault("Read", id, nil); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.sessions[id]
	if !ok {
		return nil, session.ErrNotFound
	}
	from, to = max(from, 1), min(to, r.session.Tail)
	if from > to {
		return nil, nil
	}
	var out []ledger.Entry
	for _, e := range r.entries[from-1 : to] {
		if len(kinds) == 0 || slices.Contains(kinds, e.Kind) {
			e.Value = bytes.Clone(e.Value)
			out = append(out, e)
		}
	}
	return out, nil
}

func (s *Store) State(_ context.Context, id session.ID, at session.Seq, kinds ...string) ([]session.Row, error) {
	if err := s.fault("State", id, nil); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.sessions[id]
	if !ok {
		return nil, session.ErrNotFound
	}
	newest := map[row]hash{}
	for _, v := range r.rows {
		if v.seq > at {
			break
		}
		if len(kinds) == 0 || slices.Contains(kinds, v.row.kind) {
			newest[v.row] = v.hash
		}
	}
	rows := slices.SortedFunc(maps.Keys(newest), func(a, b row) int {
		return cmp.Or(cmp.Compare(a.kind, b.kind), cmp.Compare(a.key, b.key))
	})
	out := make([]session.Row, 0, len(rows))
	for _, row := range rows {
		if h := newest[row]; h != (hash{}) {
			out = append(out, session.Row{Kind: row.kind, Key: row.key, Value: bytes.Clone(s.values[r.session.Root][h])})
		}
	}
	return out, nil
}

func (s *Store) Owned(_ context.Context, addr string) ([]session.ID, error) {
	if err := s.fault("Owned", "", nil); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []session.ID
	for id, r := range s.sessions {
		if r.session.Owner == addr && !r.session.Ended {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

func (s *Store) Publish(_ context.Context, id session.ID, through session.Seq) error {
	if err := s.fault("Publish", id, nil); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.sessions[id]
	if !ok {
		return session.ErrNotFound
	}
	r.session.Published = max(r.session.Published, through)
	return nil
}

func (s *Store) Unpublished(_ context.Context, addr string) ([]session.ID, error) {
	if err := s.fault("Unpublished", "", nil); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []session.ID
	for id, r := range s.sessions {
		if r.session.Owner == addr && r.session.Published < r.session.Tail {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

func (s *Store) Children(_ context.Context, id session.ID) ([]session.ID, error) {
	if err := s.fault("Children", id, nil); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []session.ID
	for child, r := range s.sessions {
		if r.session.Parent == id {
			ids = append(ids, child)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

func (s *Store) Delete(_ context.Context, root session.ID) error {
	if err := s.fault("Delete", root, nil); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, r := range s.sessions {
		if r.session.Root == root {
			delete(s.sessions, id)
		}
	}
	delete(s.values, root)
	return nil
}
