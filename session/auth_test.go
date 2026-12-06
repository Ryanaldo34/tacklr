package session_test

import (
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs/mount"

	"github.com/ryanaldo34/tacklr/session"
)

// TestAuthContext_dropsRebindsAndGivesTheTurnTheTokenOfEachRecipe: an auth
// context drops a recipe by its provider and rebinds another by its alias;
// a binding with no alias rebinds none.
// The rebound recipe keeps the source ids it found before and holds no
// token. A turn then gets one binding for that recipe, with the recipe's
// params and the first real token of its provider.
func TestAuthContext_dropsRebindsAndGivesTheTurnTheTokenOfEachRecipe(t *testing.T) {
	t.Parallel()
	// Arrange
	start := []session.MountRecipe{
		{Provider: "gdrive", Alias: "docs", Params: map[string]string{mount.ParamName: "docs", mount.ParamFolderID: "fld-1"},
			SourceIDs: []string{mount.ParamFolderID + ":fld-1", "file:abc"}},
		{Provider: "local", Alias: "scratch", Params: map[string]string{mount.ParamName: "scratch"}},
	}
	rebind := session.AuthContext{Drop: []string{"local"}, Bindings: []mount.Binding{{
		Provider: "gdrive",
		Params:   map[string]string{mount.ParamName: "docs", mount.ParamFolderID: "fld-1"},
		Auth:     mount.Credential{Token: "x"},
		Writable: true,
	}, {Provider: "gdrive", Point: "relative", Auth: mount.Credential{Token: "y"}}}}
	turn := session.AuthContext{Bindings: []mount.Binding{
		{Provider: "gdrive", Auth: mount.Credential{Token: " "}}, // a blank token is not a credential
		{Provider: "gdrive", Auth: mount.Credential{Token: "tok-2"}},
	}}

	// Act
	recipes := rebind.Apply(start)
	binds := turn.Bind(recipes)

	// Assert
	if len(recipes) != 1 || recipes[0].Alias != "docs" || !slices.Equal(recipes[0].SourceIDs, []string{mount.ParamFolderID + ":fld-1", "file:abc"}) {
		t.Fatalf("recipes = %+v, want docs alone with its source ids kept", recipes)
	}
	if len(binds) != 1 || binds[0].Auth.Token != "tok-2" || binds[0].Params[mount.ParamFolderID] != "fld-1" || !binds[0].Writable {
		t.Fatalf("bindings = %+v, want docs with tok-2, its folder and writable", binds)
	}
}

// TestAuthContextBind_bindsOnlyTheRecipesWhoseProviderHasAToken: a recipe
// whose provider brought no token this turn gets no binding, and one
// without params gets just its name.
func TestAuthContextBind_bindsOnlyTheRecipesWhoseProviderHasAToken(t *testing.T) {
	t.Parallel()
	// Arrange
	recipes := []session.MountRecipe{{Provider: "gdrive", Alias: "docs"}, {Provider: "s3", Alias: "bucket"}}
	auth := session.AuthContext{Bindings: []mount.Binding{{Provider: "gdrive", Auth: mount.Credential{Token: "tok"}}}}

	// Act
	binds := auth.Bind(recipes)

	// Assert
	if len(binds) != 1 || binds[0].Alias() != "docs" || binds[0].Auth.Token != "tok" || len(binds[0].Params) != 1 {
		t.Fatalf("bindings = %+v, want docs alone, with its name and the token", binds)
	}
}

// TestAuthContext_aNewAliasMountsWithItsOwnToken: a binding whose alias no
// recipe has adds one, which the turn binds with the token given for that
// alias.
func TestAuthContext_aNewAliasMountsWithItsOwnToken(t *testing.T) {
	t.Parallel()
	// Arrange
	auth := session.AuthContext{Bindings: []mount.Binding{
		{Provider: "gdrive", Params: map[string]string{mount.ParamName: "notes"}, Auth: mount.Credential{Token: "notes-tok"}},
		{Provider: "gdrive", Auth: mount.Credential{Token: "drive-tok"}},
	}}

	// Act
	binds := auth.Bind(auth.Apply(nil))

	// Assert
	if len(binds) != 1 || binds[0].Alias() != "notes" || binds[0].Auth.Token != "notes-tok" {
		t.Fatalf("bindings = %+v, want notes with its own token", binds)
	}
}

// TestAuthContext_withoutSecretsKeepsTheBindingsButNoCredential: a copy
// without secrets keeps each binding's provider, params and access, and
// no credential; the original keeps its own.
func TestAuthContext_withoutSecretsKeepsTheBindingsButNoCredential(t *testing.T) {
	t.Parallel()
	// Arrange
	auth := session.AuthContext{Drop: []string{"s3"}, Bindings: []mount.Binding{{Provider: "gdrive", Params: map[string]string{mount.ParamName: "docs"}, Auth: mount.Credential{Token: "tok"}, Writable: true}}}

	// Act
	bare := auth.WithoutSecrets()
	bare.Bindings[0].Params[mount.ParamName] = "changed"

	// Assert
	if b := bare.Bindings[0]; b.Auth != (mount.Credential{}) || b.Provider != "gdrive" || !b.Writable || !slices.Equal(bare.Drop, auth.Drop) {
		t.Fatalf("without secrets = %+v, want the binding without its credential", bare)
	}
	if b := auth.Bindings[0]; b.Auth.Token != "tok" || b.Params[mount.ParamName] != "docs" {
		t.Fatalf("the original became %+v, want it as it was", b)
	}
}

// TestAuthContext_renewReplacesTheTokenOfItsFolderOrAddsIt: a renewed
// binding replaces the credential of the binding of its folder, and one of
// a folder the context has no binding of is added.
func TestAuthContext_renewReplacesTheTokenOfItsFolderOrAddsIt(t *testing.T) {
	t.Parallel()
	// Arrange
	folder := func(name, token string) mount.Binding {
		return mount.Binding{Provider: "gdrive", Params: map[string]string{mount.ParamName: name}, Auth: mount.Credential{Token: token}}
	}
	auth := session.AuthContext{Bindings: []mount.Binding{folder("docs", "old")}}

	// Act
	renewed := auth.Renew([]mount.Binding{folder("docs", "new"), folder("specs", "fresh")})

	// Assert
	var tokens []string
	for _, b := range renewed.Bindings {
		tokens = append(tokens, b.Alias()+"="+b.Auth.Token)
	}
	if !slices.Equal(tokens, []string{"docs=new", "specs=fresh"}) || auth.Bindings[0].Auth.Token != "old" {
		t.Fatalf("renewed %v, original %q; want docs renewed and specs added, the original kept", tokens, auth.Bindings[0].Auth.Token)
	}
}
