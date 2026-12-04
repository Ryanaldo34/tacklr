package brain

import (
	"bytes"
	"cmp"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

const defaultRRFk = 60

// rrf fuses best-first lists by reciprocal rank fusion (Cormack, Clarke and
// Buettcher, 2009): an item scores the sum of 1/(k+r) over the lists that
// rank it at 1-based r, so the lists' own scores, which are not comparable,
// play no part. The first list that ranks an item supplies it, and merge
// folds each later copy into it. The result is best first; tie orders equal
// scores.
func rrf[T any, K comparable](k int, lists [][]T, key func(T) K, score func(*T) *float64, merge func(into *T, from T), tie func(a, b T) int) []T {
	at := map[K]int{}
	var out []T
	for _, list := range lists {
		for rank, item := range list {
			i, ok := at[key(item)]
			if !ok {
				i = len(out)
				at[key(item)] = i
				*score(&item) = 0
				out = append(out, item)
			} else {
				merge(&out[i], item)
			}
			*score(&out[i]) += 1 / float64(k+rank+1)
		}
	}
	slices.SortStableFunc(out, func(a, b T) int { return cmp.Or(cmp.Compare(*score(&b), *score(&a)), tie(a, b)) })
	return out
}

func scoredScore(h *ScoredID) *float64 { return &h.Score }

// mergeScored keeps the newest time of a and b and fills what a lacks from b.
func mergeScored(a *ScoredID, b ScoredID) {
	if b.UpdatedAt.After(a.UpdatedAt) {
		a.UpdatedAt = b.UpdatedAt
	}
	a.ParentID = cmp.Or(a.ParentID, b.ParentID)
	a.Title = cmp.Or(a.Title, b.Title)
	a.Content = cmp.Or(a.Content, b.Content)
	a.Position = cmp.Or(a.Position, b.Position)
	if a.Properties == nil {
		a.Properties = b.Properties
	}
}

func cmpUUID(a, b uuid.UUID) int {
	return bytes.Compare(a[:], b[:])
}

// sortScored orders parts by score desc, then updated_at desc, then id asc.
func sortScored(parts []ScoredID) {
	slices.SortFunc(parts, func(a, b ScoredID) int {
		return cmp.Or(cmp.Compare(b.Score, a.Score), b.UpdatedAt.Compare(a.UpdatedAt), cmpUUID(a.ID, b.ID))
	})
}

// TitleFirst moves the hits whose title is query, ignoring case and
// surrounding space, to the front, keeping the order otherwise: how a
// store's exact search ranks an exact title match first.
func TitleFirst(hits []ScoredID, query string) []ScoredID {
	query = strings.TrimSpace(query)
	out := make([]ScoredID, 0, len(hits))
	var rest []ScoredID
	for _, h := range hits {
		if strings.EqualFold(strings.TrimSpace(h.Title), query) {
			out = append(out, h)
		} else {
			rest = append(rest, h)
		}
	}
	return append(out, rest...)
}

// Ranking is how a backend fuses ranked lists: reciprocal rank fusion with
// constant RRFk (0 is 60), after each list is aged by exp(-Decay * age in
// days) and re-sorted. Decay 0 keeps the lists as ranked. Now is the clock
// for age (nil is time.Now).
type Ranking struct {
	RRFk  int
	Decay float64
	Now   func() time.Time
}

// Fuse ages each list by UpdatedAt, fuses them, and returns the hits best
// first. The lists are changed in place.
func (r Ranking) Fuse(lists ...[]ScoredID) []ScoredID {
	age(r, lists, scoredScore, func(h ScoredID) time.Time { return h.UpdatedAt })
	return rrf(cmp.Or(r.RRFk, defaultRRFk), lists, func(h ScoredID) uuid.UUID { return h.ID }, scoredScore, mergeScored,
		func(a, b ScoredID) int { return cmp.Or(b.UpdatedAt.Compare(a.UpdatedAt), cmpUUID(a.ID, b.ID)) })
}

// FuseEdges fuses ranked edge lists the same way, best first. An edge in
// several lists keeps its first hit's metadata; decay uses Meta.UpdatedAt.
func (r Ranking) FuseEdges(lists ...[]EdgeSearchHit) []EdgeSearchHit {
	type edgeKey struct {
		from, to uuid.UUID
		rel      string
	}
	score := func(h *EdgeSearchHit) *float64 { return &h.Score }
	age(r, lists, score, func(h EdgeSearchHit) time.Time { return h.Meta.UpdatedAt })
	return rrf(cmp.Or(r.RRFk, defaultRRFk), lists, func(h EdgeSearchHit) edgeKey { return edgeKey{h.FromID, h.ToID, h.RelationType} }, score,
		func(*EdgeSearchHit, EdgeSearchHit) {}, func(EdgeSearchHit, EdgeSearchHit) int { return 0 })
}

// age multiplies each list's scores by exp(-Decay * age in days) and
// re-sorts it, best first. A zero time does not age.
func age[T any](r Ranking, lists [][]T, score func(*T) *float64, at func(T) time.Time) {
	if r.Decay <= 0 {
		return
	}
	now := time.Now()
	if r.Now != nil {
		now = r.Now()
	}
	for _, list := range lists {
		for i := range list {
			if t := at(list[i]); !t.IsZero() {
				*score(&list[i]) *= math.Exp(-r.Decay * max(now.Sub(t).Hours()/24, 0))
			}
		}
		slices.SortStableFunc(list, func(a, b T) int { return cmp.Compare(*score(&b), *score(&a)) })
	}
}
