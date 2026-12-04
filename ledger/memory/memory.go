// Package memory is a ledger.Store in process memory: the ledger of a
// single process that needs no durability, and of tests.
package memory

import (
	"bytes"
	"cmp"
	"context"
	"maps"
	"slices"
	"sync"

	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/session"
)

// Store is a ledger.Store in memory. Its zero value is not usable; use New.
type Store struct {
	mu       sync.Mutex
	sessions map[session.ID]*record
	// values are each tree's row values by hash.
	values map[session.ID]map[ledger.Hash][]byte
}

type record struct {
	session ledger.Session
	entries []ledger.Entry
	// rows are the checkpoint's row versions in Seq order; a deleted row's
	// version has a zero hash.
	rows []version
}

type version struct {
	seq  session.Seq
	row  session.CheckpointRow
	hash ledger.Hash
}

// New returns an empty Store.
func New() *Store {
	return &Store{sessions: map[session.ID]*record{}, values: map[session.ID]map[ledger.Hash][]byte{}}
}

func (s *Store) Create(_ context.Context, sess ledger.Session, entries []ledger.Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[sess.ID]; ok {
		return session.ErrExists
	}
	sess.Mounts = cloneMounts(sess.Mounts)
	sess.Tail, sess.Owner.Token = 0, 1
	r := &record{session: sess}
	s.sessions[sess.ID] = r
	s.add(r, entries)
	return nil
}

func (s *Store) Session(_ context.Context, id session.ID) (ledger.Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.sessions[id]
	if !ok {
		return ledger.Session{}, session.ErrNotFound
	}
	sess := r.session
	sess.Mounts = cloneMounts(sess.Mounts)
	return sess, nil
}

func (s *Store) Append(_ context.Context, id session.ID, tok ledger.Token, tail session.Seq, entries []ledger.Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.sessions[id]
	switch {
	case !ok:
		return session.ErrNotFound
	case tok != r.session.Owner.Token:
		return ledger.ErrFenced
	case tail != r.session.Tail:
		return ledger.ErrConflict
	}
	s.add(r, entries)
	return nil
}

// add appends entries to r's log, and their rows to its checkpoint. Call
// it with s.mu held.
func (s *Store) add(r *record, entries []ledger.Entry) {
	values := s.values[r.session.Root]
	if values == nil {
		values = map[ledger.Hash][]byte{}
		s.values[r.session.Root] = values
	}
	for _, e := range entries {
		r.session.Tail++
		for _, c := range e.Changes {
			v := version{seq: r.session.Tail, row: session.CheckpointRow{Kind: c.Kind, Key: c.Key}}
			if !c.Delete {
				v.hash = ledger.HashOf(c.Value)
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

func (s *Store) Last(_ context.Context, id session.ID, kind ledger.Kind) (ledger.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.sessions[id]
	if !ok {
		return ledger.Entry{}, session.ErrNotFound
	}
	for _, e := range slices.Backward(r.entries) {
		if e.Kind == kind {
			e.Value = bytes.Clone(e.Value)
			return e, nil
		}
	}
	return ledger.Entry{}, nil
}

func (s *Store) From(_ context.Context, id session.ID, kind ledger.Kind) ([]ledger.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.sessions[id]
	if !ok {
		return nil, session.ErrNotFound
	}
	from := 0
	for i, e := range slices.Backward(r.entries) {
		if e.Kind == kind {
			from = i
			break
		}
	}
	out := slices.Clone(r.entries[from:])
	for i := range out {
		out[i].Value = bytes.Clone(out[i].Value)
	}
	return out, nil
}

func (s *Store) Checkpoint(_ context.Context, id session.ID, at session.Seq) ([]session.CheckpointEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.sessions[id]
	if !ok {
		return nil, session.ErrNotFound
	}
	newest := map[session.CheckpointRow]ledger.Hash{}
	for _, v := range r.rows {
		if v.seq > at {
			break
		}
		newest[v.row] = v.hash
	}
	rows := slices.SortedFunc(maps.Keys(newest), func(a, b session.CheckpointRow) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Key, b.Key))
	})
	out := make([]session.CheckpointEntry, 0, len(rows))
	for _, row := range rows {
		if h := newest[row]; h != (ledger.Hash{}) {
			out = append(out, session.CheckpointEntry{Kind: row.Kind, Key: row.Key, Value: bytes.Clone(s.values[r.session.Root][h])})
		}
	}
	return out, nil
}

func (s *Store) Acquire(_ context.Context, id session.ID, addr string, expect ledger.Token) (ledger.Token, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.sessions[id]
	if !ok {
		return 0, session.ErrNotFound
	}
	if r.session.Owner.Token != expect {
		return 0, ledger.ErrFenced
	}
	r.session.Owner = ledger.Owner{Addr: addr, Token: expect + 1}
	return expect + 1, nil
}

func (s *Store) Owned(_ context.Context, addr string) ([]session.ID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []session.ID
	for id, r := range s.sessions {
		if r.session.Owner.Addr == addr {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

func (s *Store) Children(_ context.Context, id session.ID) ([]session.ID, error) {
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

func cloneMounts(mounts []session.MountRecipe) []session.MountRecipe {
	out := slices.Clone(mounts)
	for i := range out {
		out[i].Params, out[i].SourceIDs = maps.Clone(out[i].Params), slices.Clone(out[i].SourceIDs)
	}
	return out
}
