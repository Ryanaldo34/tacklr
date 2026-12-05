package brain

import (
	"fmt"
	"slices"
	"strings"
)

// RelationSpec is one relation an agent may link records with: its label,
// what it means, and the kinds each end may be. An empty From or To takes
// any kind.
type RelationSpec struct {
	Relation    string
	Description string
	From, To    []string
}

// WithRelations limits the relations Link creates to specs, each between
// records of the kinds it names. Without it any relation goes.
func WithRelations(specs ...RelationSpec) EngineOption {
	return func(eng *Engine) { eng.relations = specs }
}

// Relations are the relations WithRelations set.
func (e *Engine) Relations() []RelationSpec { return e.relations }

// checkRelation checks that rel may join a record of kind from to one of
// kind to.
func (e *Engine) checkRelation(rel, from, to string) error {
	if len(e.relations) == 0 {
		return nil
	}
	i := slices.IndexFunc(e.relations, func(r RelationSpec) bool { return r.Relation == rel })
	if i < 0 {
		names := make([]string, len(e.relations))
		for j, r := range e.relations {
			names[j] = r.Relation
		}
		return fmt.Errorf("%w: relation %q; relations: %s", ErrInvalid, rel, strings.Join(names, ", "))
	}
	return e.relations[i].ends(from, to)
}

// ends checks that a link of s may go from a record of kind from to one of
// kind to.
func (s RelationSpec) ends(from, to string) error {
	if len(s.From) > 0 && !slices.Contains(s.From, from) {
		return fmt.Errorf("%w: %s links from %s, not %s", ErrInvalid, s.Relation, strings.Join(s.From, " or "), from)
	}
	if len(s.To) > 0 && !slices.Contains(s.To, to) {
		return fmt.Errorf("%w: %s links to %s, not %s", ErrInvalid, s.Relation, strings.Join(s.To, " or "), to)
	}
	return nil
}
