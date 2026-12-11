package brain

import (
	"fmt"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// WithRelations limits the relations Link creates to specs, each between
// records of the kinds it names. Without it any relation goes.
func WithRelations(specs ...knowledge.RelationSpec) EngineOption {
	return func(eng *Engine) { eng.relations = specs }
}

// checkRelation checks that rel may join a record of kind from to one of
// kind to.
func (e *Engine) checkRelation(rel, from, to string) error {
	if len(e.relations) == 0 {
		return nil
	}
	i := slices.IndexFunc(e.relations, func(r knowledge.RelationSpec) bool { return r.Relation == rel })
	if i < 0 {
		names := make([]string, len(e.relations))
		for j, r := range e.relations {
			names[j] = r.Relation
		}
		return fmt.Errorf("%w: relation %q; relations: %s", ErrInvalid, rel, strings.Join(names, ", "))
	}
	return relationEnds(e.relations[i], from, to)
}

// relationEnds checks that a link of s may go from a record of kind from to one of
// kind to.
func relationEnds(s knowledge.RelationSpec, from, to string) error {
	if len(s.From) > 0 && !slices.Contains(s.From, from) {
		return fmt.Errorf("%w: %s links from %s, not %s", ErrInvalid, s.Relation, strings.Join(s.From, " or "), from)
	}
	if len(s.To) > 0 && !slices.Contains(s.To, to) {
		return fmt.Errorf("%w: %s links to %s, not %s", ErrInvalid, s.Relation, strings.Join(s.To, " or "), to)
	}
	return nil
}
