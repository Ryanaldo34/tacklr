package session

import (
	"maps"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Apply is recipes updated from a's drops and bindings: Drop is applied
// first, then each binding with an alias upserts that recipe; recipes is
// not modified.
func (a AuthContext) Apply(recipes []MountRecipe) []MountRecipe {
	out := slices.DeleteFunc(slices.Clone(recipes), func(r MountRecipe) bool {
		return slices.ContainsFunc(a.Drop, func(d string) bool {
			d = strings.TrimSpace(d)
			return r.Alias == d || r.Provider == d
		})
	})
	for _, b := range a.Bindings {
		alias := b.Alias()
		if alias == "" {
			continue
		}
		params := cloneParams(b.Params)
		params[mount.ParamName] = alias
		rec := MountRecipe{Provider: b.Provider, Alias: alias, Params: params, Writable: b.Writable}
		if i := slices.IndexFunc(out, func(r MountRecipe) bool { return r.Alias == alias }); i >= 0 {
			out[i] = rec
		} else {
			out = append(out, rec)
		}
	}
	return out
}

// Bind is the mounts of recipes for one turn: each recipe as a binding,
// whose credential the host's Credentials gives by its name.
func Bind(recipes []MountRecipe) []mount.Binding {
	out := make([]mount.Binding, 0, len(recipes))
	for _, r := range recipes {
		params := cloneParams(r.Params)
		params[mount.ParamName] = r.Alias
		out = append(out, mount.Binding{
			Provider: r.Provider,
			Params:   params,
			Writable: r.Writable,
		})
	}
	return out
}

func cloneParams(p map[string]string) map[string]string {
	out := maps.Clone(p)
	if out == nil {
		out = map[string]string{}
	}
	return out
}
