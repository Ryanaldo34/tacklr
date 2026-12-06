package session

import (
	"maps"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

var sourceParamKeys = []string{
	mount.ParamFolderID,
	mount.ParamItemID,
	mount.ParamDriveID,
	mount.ParamSiteID,
}

// Apply is recipes updated from a's drops and bindings: Drop is applied
// first, then each binding with an alias upserts that recipe. The returned
// recipes hold no tokens; recipes is not modified.
func (a AuthContext) Apply(recipes []MountRecipe) []MountRecipe {
	auth := a
	out := cloneRecipes(recipes)
	if len(auth.Drop) > 0 {
		filtered := out[:0]
		for _, r := range out {
			if dropRecipe(r, auth.Drop) {
				continue
			}
			filtered = append(filtered, r)
		}
		out = filtered
	}
	for _, b := range auth.Bindings {
		alias := b.Alias()
		if alias == "" {
			continue
		}
		rec := recipeFromBinding(b, alias)
		replaced := false
		for i, existing := range out {
			if existing.Alias == alias {
				rec.SourceIDs = mergeSourceIDs(existing.SourceIDs, rec.SourceIDs)
				out[i] = rec
				replaced = true
				break
			}
		}
		if !replaced {
			out = append(out, rec)
		}
	}
	return out
}

// Bind is the secret-bearing mounts of recipes for one turn: each
// recipe whose alias or provider has a token on a, with that token.
func (a AuthContext) Bind(recipes []MountRecipe) []mount.Binding {
	byProvider, byAlias := tokenIndex(a)
	out := make([]mount.Binding, 0, len(recipes))
	for _, r := range recipes {
		cred, ok := byAlias[r.Alias]
		if !ok {
			cred, ok = byProvider[r.Provider]
		}
		if !ok {
			continue
		}
		params := cloneParams(r.Params)
		params[mount.ParamName] = r.Alias
		out = append(out, mount.Binding{
			Provider: r.Provider,
			Point:    mount.WorkspacePoint,
			Auth:     cred,
			Params:   params,
			Writable: r.Writable,
		})
	}
	return out
}

// Renew is a with the credentials of renewed, bindings whose tokens a
// source refreshed: each replaces the credential of a's binding of its
// folder (alias), or is added when a has none.
func (a AuthContext) Renew(renewed []mount.Binding) AuthContext {
	out := AuthContext{Drop: a.Drop, Bindings: slices.Clone(a.Bindings)}
	for _, b := range renewed {
		i := slices.IndexFunc(out.Bindings, func(o mount.Binding) bool { return o.Alias() == b.Alias() })
		if i < 0 {
			out.Bindings = append(out.Bindings, b)
			continue
		}
		out.Bindings[i].Auth = b.Auth
	}
	return out
}

func recipeFromBinding(b mount.Binding, alias string) MountRecipe {
	params := cloneParams(b.Params)
	params[mount.ParamName] = alias
	return MountRecipe{
		Provider:  b.Provider,
		Alias:     alias,
		Params:    params,
		SourceIDs: sourceIDs(params),
		Writable:  b.Writable,
	}
}

func sourceIDs(params map[string]string) []string {
	var ids []string
	for _, k := range sourceParamKeys {
		v := strings.TrimSpace(params[k])
		if v == "" {
			continue
		}
		ids = append(ids, k+":"+v)
	}
	return ids
}

func mergeSourceIDs(a, b []string) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, id := range slices.Concat(a, b) {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func dropRecipe(r MountRecipe, drop []string) bool {
	for _, d := range drop {
		d = strings.TrimSpace(d)
		if r.Alias == d || r.Provider == d {
			return true
		}
	}
	return false
}

func tokenIndex(auth AuthContext) (byProvider, byAlias map[string]mount.Credential) {
	byProvider = make(map[string]mount.Credential)
	byAlias = make(map[string]mount.Credential)
	for _, b := range auth.Bindings {
		if strings.TrimSpace(b.Auth.Token) == "" {
			continue
		}
		if b.Provider != "" {
			byProvider[b.Provider] = b.Auth
		}
		if alias := b.Alias(); alias != "" {
			byAlias[alias] = b.Auth
		}
	}
	return
}

func cloneParams(p map[string]string) map[string]string {
	out := maps.Clone(p)
	if out == nil {
		out = map[string]string{}
	}
	return out
}

func cloneRecipes(in []MountRecipe) []MountRecipe {
	if len(in) == 0 {
		return nil
	}
	out := make([]MountRecipe, len(in))
	for i, r := range in {
		out[i] = r
		out[i].Params = maps.Clone(r.Params)
		out[i].SourceIDs = slices.Clone(r.SourceIDs)
	}
	return out
}
