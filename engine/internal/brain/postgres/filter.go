package postgres

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
)

// filterSQL compiles plan into a WHERE fragment that begins with AND, and its
// bound arguments from $startArg on. col maps a column (kind, title,
// properties, created_at, updated_at) to the SQL expression to test. A
// property compares as typed jsonb, so a value matches only one of the same
// JSON type, as brain.FilterPlan.Match decides. Property keys are safe in
// SQL: Filter.Plan accepts only letters, digits and underscores.
func filterSQL(plan brain.FilterPlan, col func(string) string, startArg int) (string, []any) {
	var b strings.Builder
	var args []any
	arg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", startArg+len(args)-1)
	}
	for _, c := range plan {
		b.WriteString(" AND ")
		switch {
		case c.Op == brain.OpGte:
			b.WriteString(col(c.Field) + " >= " + arg(c.Time))
		case c.Op == brain.OpLt:
			b.WriteString(col(c.Field) + " < " + arg(c.Time))
		case c.Property:
			vals := make([]string, len(c.Values))
			for i, v := range c.Values {
				raw, _ := json.Marshal(v)
				vals[i] = string(raw)
			}
			b.WriteString(col("properties") + "->'" + c.Field + "' = ANY(" + arg(vals) + "::jsonb[])")
		default:
			vals := make([]string, len(c.Values))
			for i, v := range c.Values {
				vals[i] = fmt.Sprint(v)
			}
			b.WriteString(col(c.Field) + " = ANY(" + arg(vals) + "::text[])")
		}
	}
	return b.String(), args
}
