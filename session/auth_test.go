package session_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/vfs/mount"

	"github.com/ryanaldo34/tacklr/session"
)

// TestAuthContext_dropsRebindsAndTheTurnBindsEachRecipe: an auth context
// drops a recipe by its provider and rebinds another by its alias; a
// binding with no alias rebinds none. A turn binds the rebound recipe with
// its params.
func TestAuthContext_dropsRebindsAndTheTurnBindsEachRecipe(t *testing.T) {
	t.Parallel()
	// Arrange
	start := []session.MountRecipe{
		{Provider: "gdrive", Alias: "docs", Params: map[string]string{mount.ParamName: "docs", mount.ParamFolderID: "fld-0"}},
		{Provider: "local", Alias: "scratch", Params: map[string]string{mount.ParamName: "scratch"}},
	}
	rebind := session.AuthContext{Drop: []string{"local"}, Bindings: []mount.Binding{{
		Provider: "gdrive",
		Params:   map[string]string{mount.ParamName: "docs", mount.ParamFolderID: "fld-1"},
		Writable: true,
	}, {Provider: "gdrive"}}}

	// Act
	recipes := rebind.Apply(start)
	binds := session.Bind(recipes)

	// Assert
	if len(recipes) != 1 || recipes[0].Alias != "docs" || start[0].Params[mount.ParamFolderID] != "fld-0" {
		t.Fatalf("recipes = %+v, the start %+v; want docs alone, and the start as it was", recipes, start)
	}
	if len(binds) != 1 || binds[0].Provider != "gdrive" || binds[0].Params[mount.ParamFolderID] != "fld-1" || !binds[0].Writable {
		t.Fatalf("bindings = %+v, want docs with its folder and writable", binds)
	}
}

// TestAuthContext_aNewAliasMountsByItsName: a binding whose alias no
// recipe has adds one, which a turn binds with its name.
func TestAuthContext_aNewAliasMountsByItsName(t *testing.T) {
	t.Parallel()
	// Arrange
	auth := session.AuthContext{Bindings: []mount.Binding{{Provider: "gdrive", Params: map[string]string{mount.ParamName: "notes"}}}}
	recipes := auth.Apply(nil)
	recipes[0].Params = nil

	// Act
	binds := session.Bind(recipes)

	// Assert
	if len(binds) != 1 || binds[0].Alias() != "notes" || len(binds[0].Params) != 1 {
		t.Fatalf("bindings = %+v, want notes with just its name", binds)
	}
}
