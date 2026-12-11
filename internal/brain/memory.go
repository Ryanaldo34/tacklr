package brain

import (
	"cmp"
	"context"
	"fmt"
	"iter"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// MemoryStore is an in-process Store for tests, fixtures and offline hosts.
// It fuses its channels by reciprocal rank.
type MemoryStore struct {
	// Embedding embeds objects, parts and queries; set it before the first
	// call. None means lexical search only.
	Embedding Embedding
	mu        sync.RWMutex
	objects   map[uuid.UUID]Object
	kinds     map[string]knowledge.KindSpec
	treeRevs  map[uuid.UUID]int64
}

// NewMemoryStore returns an empty memory-backed store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		objects:  make(map[uuid.UUID]Object),
		kinds:    make(map[string]knowledge.KindSpec),
		treeRevs: make(map[uuid.UUID]int64),
	}
}

// Put implements Store. It embeds obj.Text before it takes the lock, and
// clones maps and slices so callers cannot change the store through them.
func (s *MemoryStore) Put(ctx context.Context, scope Scope, in Indexed) (Object, error) {
	obj, err := s.Embedding.Index(ctx, in)
	if err != nil {
		return Object{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkPutLocked(scope, obj); err != nil {
		return Object{}, err
	}
	return s.storeLocked(obj), nil
}

// PutTree implements Store: it reads the tree's revision and reusable parts,
// embeds only new parts in batches, then commits under the lock, failing
// with ErrConflict when another tree write committed first.
func (s *MemoryStore) PutTree(ctx context.Context, scope Scope, parent Indexed, parts iter.Seq2[Indexed, error]) (Object, error) {
	p, err := s.Embedding.Index(ctx, parent)
	if err != nil {
		return Object{}, err
	}
	model := s.Embedding.Model()
	s.mu.RLock()
	rev := s.treeRevs[p.ID]
	reusable := map[uuid.UUID]struct{}{}
	for id, obj := range s.objects {
		if obj.ParentID != nil && *obj.ParentID == p.ID && live(scope, obj) && obj.EmbeddingModel == model {
			reusable[id] = struct{}{}
		}
	}
	s.mu.RUnlock()
	var staged []TreePart
	var mu sync.Mutex
	_, err = s.Embedding.EmbedBatches(ctx, parts, func(id uuid.UUID) bool {
		_, ok := reusable[id]
		return ok
	}, func(_ context.Context, batch []TreePart) error {
		mu.Lock()
		defer mu.Unlock()
		staged = append(staged, batch...)
		return nil
	})
	if err != nil {
		return Object{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkPutLocked(scope, p); err != nil {
		return Object{}, err
	}
	if s.treeRevs[p.ID] != rev {
		return Object{}, fmt.Errorf("%w: tree %s changed since revision %d", ErrConflict, p.ID, rev)
	}
	keep := make(map[uuid.UUID]struct{}, len(staged))
	for _, part := range staged {
		keep[part.Object.ID] = struct{}{}
		if old, ok := s.objects[part.Object.ID]; part.Reused && (!ok || old.ParentID == nil || *old.ParentID != p.ID) {
			return Object{}, fmt.Errorf("%w: reused part %s is gone", ErrConflict, part.Object.ID)
		}
	}
	for id, obj := range s.objects {
		if _, ok := keep[id]; !ok && obj.ParentID != nil && *obj.ParentID == p.ID {
			delete(s.objects, id)
		}
	}
	stored := s.storeLocked(p)
	for _, part := range staged {
		obj := part.Object
		if part.Reused {
			old := s.objects[obj.ID]
			old.Position, old.Properties, old.Namespace, old.Readers, old.DeletedAt = obj.Position, obj.Properties, obj.Namespace, obj.Readers, nil
			obj = old
		}
		s.storeLocked(obj)
	}
	s.treeRevs[p.ID] = rev + 1
	return stored, nil
}

// checkPutLocked enforces the Store write guard: a row that already holds
// obj.ID is visible under scope.
func (s *MemoryStore) checkPutLocked(scope Scope, obj Object) error {
	if old, ok := s.objects[obj.ID]; ok && !scope.CanRead(old) {
		return fmt.Errorf("%w: %s", ErrNotFound, obj.ID)
	}
	return nil
}

// storeLocked writes a copy of an already-checked obj and returns it.
func (s *MemoryStore) storeLocked(obj Object) Object {
	obj = obj.clone()
	if obj.Properties == nil {
		obj.Properties = map[string]any{}
	}
	s.objects[obj.ID] = obj
	return obj.clone()
}

// SoftDelete implements Store.
func (s *MemoryStore) SoftDelete(_ context.Context, scope Scope, id uuid.UUID, deletedAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, ok := s.objects[id]
	if !ok || !live(scope, obj) {
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	for cid, c := range s.objects {
		if cid == id || (c.ParentID != nil && *c.ParentID == id && c.DeletedAt == nil) {
			c.DeletedAt = &deletedAt
			c.UpdatedAt = deletedAt
			s.objects[cid] = c
		}
	}
	return nil
}

// PurgeDeleted implements Store.
func (s *MemoryStore) PurgeDeleted(_ context.Context, scope Scope, before time.Time) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for id, obj := range s.objects {
		_, saved := obj.Namespace.Session()
		expired := (obj.DeletedAt != nil && obj.DeletedAt.Before(before)) || (saved && obj.UpdatedAt.Before(before))
		if expired && scope.Namespace.Covers(obj.Namespace) {
			delete(s.objects, id)
			delete(s.treeRevs, id)
			n++
		}
	}
	return n, nil
}

// Erase implements Store.
func (s *MemoryStore) Erase(_ context.Context, scope Scope) ([]uuid.UUID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var parents []uuid.UUID
	for id, obj := range s.objects {
		if !scope.Namespace.Covers(obj.Namespace) {
			continue
		}
		if obj.ParentID == nil {
			parents = append(parents, id)
		}
		delete(s.objects, id)
		delete(s.treeRevs, id)
	}
	return parents, nil
}

// PutKind implements Store.
func (s *MemoryStore) PutKind(_ context.Context, k knowledge.KindSpec) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kinds[k.Kind] = k
	return nil
}

// Get implements Store.
func (s *MemoryStore) Get(_ context.Context, scope Scope, id uuid.UUID) (Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.getLocked(scope, id)
}

// GetMany implements Store.
func (s *MemoryStore) GetMany(_ context.Context, scope Scope, ids []uuid.UUID) ([]Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Object, 0, len(ids))
	for _, id := range ids {
		obj, err := s.getLocked(scope, id)
		if err != nil {
			continue
		}
		out = append(out, obj)
	}
	return out, nil
}

func (s *MemoryStore) getLocked(scope Scope, id uuid.UUID) (Object, error) {
	if obj, ok := s.objects[id]; ok && live(scope, obj) {
		return obj.clone(), nil
	}
	return Object{}, fmt.Errorf("%w: %s", ErrNotFound, id)
}

// live reports whether obj is not soft-deleted and scope can read it.
func live(scope Scope, obj Object) bool {
	return obj.DeletedAt == nil && scope.CanRead(obj)
}

// GetByPath implements Store.
func (s *MemoryStore) GetByPath(_ context.Context, scope Scope, path string) (Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, obj := range s.objects {
		if got, ok := obj.Properties[PropVFSPath].(string); ok && got == path && live(scope, obj) {
			return obj.clone(), nil
		}
	}
	return Object{}, fmt.Errorf("%w: no object has path %s", ErrNotFound, path)
}

// GetTree implements Store.
func (s *MemoryStore) GetTree(_ context.Context, scope Scope, id uuid.UUID, q PartQuery) (Tree, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	obj, err := s.getLocked(scope, id)
	if err != nil {
		return Tree{}, err
	}
	t := Tree{Object: obj}
	record := obj.ID
	if obj.ParentID != nil {
		record = *obj.ParentID
		if parent, err := s.getLocked(scope, record); err == nil {
			t.Parent = &parent
		}
	}
	for _, part := range s.objects {
		switch {
		case part.ParentID == nil || *part.ParentID != record || !live(scope, part) || !q.Filters.Match(part):
		case obj.ParentID != nil && q.Around > 0 && max(part.position()-obj.position(), obj.position()-part.position()) > q.Around:
		case q.After != nil && part.key().compare(*q.After) <= 0:
		default:
			t.Parts = append(t.Parts, part.clone())
		}
	}
	slices.SortFunc(t.Parts, func(a, b Object) int { return a.key().compare(b.key()) })
	t.Total = len(t.Parts)
	if q.Limit > 0 {
		t.Parts = t.Parts[:min(len(t.Parts), q.Limit)]
	}
	return t, nil
}

func (o Object) position() int {
	if o.Position == nil {
		return 0
	}
	return *o.Position
}

// ListKinds implements Store.
func (s *MemoryStore) ListKinds(_ context.Context) ([]knowledge.KindSpec, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.SortedFunc(maps.Values(s.kinds), func(a, b knowledge.KindSpec) int {
		return strings.Compare(a.Kind, b.Kind)
	}), nil
}

// Search implements Store. It ranks records and parts by a
// TF×IDF lexical score and, unless q.Exact, by cosine similarity to the
// query's embedding (same model only; a failed query embedding leaves the
// lexical list alone); q.Exact adds case-fold substring and
// trigram overlap instead, and puts exact title matches first. The lists
// are fused by reciprocal rank.
func (s *MemoryStore) Search(ctx context.Context, scope Scope, q RecordSearch) ([]ScoredID, error) {
	if q.Query == "" {
		return s.listRecords(scope, q.Filters, q.IDs, q.Limit), nil
	}
	var vec []float32
	if !q.Exact {
		vec = s.Embedding.EmbedQuery(ctx, q.Query)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	parts := s.candidateRows(scope, q.Filters, q.IDs)
	if q.Within != uuid.Nil {
		parts = slices.DeleteFunc(parts, func(o Object) bool { return o.ParentID == nil || *o.ParentID != q.Within })
	}
	lists := [][]ScoredID{lexicalScores(parts, q.Query)}
	if q.Exact {
		lists = append(lists, trigramScores(parts, q.Query))
	} else if vec != nil {
		lists = append(lists, vectorScores(parts, s.Embedding.Model(), vec))
	}
	fused := Ranking{}.Fuse(q.Now, lists...)
	if q.Exact {
		fused = TitleFirst(fused, q.Query)
	}
	return fused[:min(len(fused), max(q.Limit, 0))], nil
}

// lexicalScores scores parts with a deterministic TF×IDF-style score.
func lexicalScores(parts []Object, query string) []ScoredID {
	qTokens := tokenize(query)
	if len(qTokens) == 0 {
		return nil
	}
	type doc struct {
		obj    Object
		tokens map[string]int
		len    int
	}
	df := make(map[string]int)
	docs := make([]doc, 0, len(parts))
	for _, obj := range parts {
		toks := tokenize(obj.searchText())
		if len(toks) == 0 {
			continue
		}
		tf := make(map[string]int, len(toks))
		for _, t := range toks {
			tf[t]++
		}
		for t := range tf {
			df[t]++
		}
		docs = append(docs, doc{obj: obj, tokens: tf, len: len(toks)})
	}
	n := float64(len(docs))
	var scored []ScoredID
	for _, d := range docs {
		var score float64
		for _, qt := range qTokens {
			if tf := float64(d.tokens[qt]); tf > 0 {
				score += (tf / float64(d.len)) * math.Log(1+n/float64(1+df[qt]))
			}
		}
		if score > 0 {
			scored = append(scored, d.obj.scored(score))
		}
	}
	sortScored(scored)
	return scored
}

// vectorScores scores parts embedded by model by cosine similarity to vec.
func vectorScores(parts []Object, model string, vec []float32) []ScoredID {
	var scored []ScoredID
	for _, obj := range parts {
		if obj.EmbeddingModel != model || len(obj.Embedding) != len(vec) {
			continue
		}
		if sim := cosine(vec, obj.Embedding); sim > 0 {
			scored = append(scored, obj.scored(float64(sim)))
		}
	}
	sortScored(scored)
	return scored
}

// trigramScores scores parts by case-fold substring, else trigram overlap.
func trigramScores(parts []Object, query string) []ScoredID {
	q := strings.ToLower(query)
	qTri := trigrams(q)
	var scored []ScoredID
	for _, obj := range parts {
		text := strings.ToLower(obj.searchText())
		score := trigramOverlap(qTri, trigrams(text))
		if text != "" && strings.Contains(text, q) {
			score = 1
		}
		if score > 0 {
			scored = append(scored, obj.scored(score))
		}
	}
	sortScored(scored)
	return scored
}

// candidateRows are the live rows scope can read whose record passes plan:
// a record itself, or a part whose parent does.
func (s *MemoryStore) candidateRows(scope Scope, plan FilterPlan, ids []uuid.UUID) []Object {
	out := make([]Object, 0)
	for _, obj := range s.objects {
		if !live(scope, obj) {
			continue
		}
		record := obj
		if obj.ParentID != nil {
			record = s.objects[*obj.ParentID]
		}
		if !plan.Match(record) || !amongIDs(ids, record.ID) {
			continue
		}
		out = append(out, obj)
	}
	return out
}

// amongIDs reports whether id is among ids, or ids is not set.
func amongIDs(ids []uuid.UUID, id uuid.UUID) bool { return len(ids) == 0 || slices.Contains(ids, id) }

// listRecords is the records under scope that plan matches (among ids when
// set), newest first, at most limit.
func (s *MemoryStore) listRecords(scope Scope, plan FilterPlan, ids []uuid.UUID, limit int) []ScoredID {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var records []Object
	for _, obj := range s.objects {
		if obj.ParentID == nil && live(scope, obj) && plan.Match(obj) && amongIDs(ids, obj.ID) {
			records = append(records, obj)
		}
	}
	slices.SortFunc(records, func(a, b Object) int {
		return cmp.Or(b.UpdatedAt.Compare(a.UpdatedAt), cmpUUID(a.ID, b.ID))
	})
	out := make([]ScoredID, 0, min(len(records), max(limit, 0)))
	for _, obj := range records[:min(len(records), max(limit, 0))] {
		out = append(out, obj.scored(0))
	}
	return out
}

func (obj Object) scored(score float64) ScoredID {
	return ScoredID{ID: obj.ID, Score: score, UpdatedAt: obj.UpdatedAt, ParentID: obj.ParentID, Title: obj.Title, Content: obj.Content, Position: obj.Position}
}

func (o Object) searchText() string {
	return strings.TrimSpace(o.Title + " " + o.Summary + " " + o.Content)
}

func tokenize(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

func cosine(a, b []float32) float32 {
	var dot, na, nb float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		na += float64(a[i]) * float64(a[i])
		nb += float64(b[i]) * float64(b[i])
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return float32(dot / (math.Sqrt(na) * math.Sqrt(nb)))
}

func trigrams(s string) map[string]struct{} {
	s = strings.ToLower(s)
	out := map[string]struct{}{}
	if len(s) < 3 {
		if s != "" {
			out[s] = struct{}{}
		}
		return out
	}
	for i := range len(s) - 2 {
		out[s[i:i+3]] = struct{}{}
	}
	return out
}

func trigramOverlap(a, b map[string]struct{}) float64 {
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	var inter int
	for t := range a {
		if _, ok := b[t]; ok {
			inter++
		}
	}
	return float64(inter) / float64(len(a)+len(b)-inter)
}

func (o Object) clone() Object {
	cp := o
	if o.Properties != nil {
		cp.Properties = maps.Clone(o.Properties)
	}
	if o.ParentID != nil {
		p := *o.ParentID
		cp.ParentID = &p
	}
	if o.Position != nil {
		p := *o.Position
		cp.Position = &p
	}
	if o.DeletedAt != nil {
		d := *o.DeletedAt
		cp.DeletedAt = &d
	}
	if o.Embedding != nil {
		cp.Embedding = slices.Clone(o.Embedding)
	}
	cp.Readers = slices.Clone(o.Readers)
	cp.Namespace = o.Namespace.Clone()
	return cp
}
