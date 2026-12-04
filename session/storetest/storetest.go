// Package storetest is the contract every SecretStorage must meet. Run it
// from a storage's own tests, so a new one cannot ship without the same
// secret rules.
package storetest

import (
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Secrets runs the SecretStorage contract against a fresh storage from
// newSecrets.
func Secrets(t *testing.T, newSecrets func(t *testing.T) session.SecretStorage) {
	t.Run("a bag with bindings replaces the session's, and nothing aliases it", func(t *testing.T) {
		ctx, s, id := t.Context(), newSecrets(t), session.ID("sess")
		expires := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
		bag := func(token string) session.Secrets {
			return session.Secrets{Auth: session.AuthContext{Bindings: []mount.Binding{{
				Provider: mount.ProviderGoogleDrive,
				Params:   map[string]string{mount.ParamName: "docs"},
				Auth:     mount.Credential{Token: token, ExpiresAt: expires},
			}}}}
		}
		noID := s.Put(ctx, "", bag("x"))
		unknown, unknownErr := s.Get(ctx, id)
		in := bag("tok-1")
		if err := s.Put(ctx, id, in); err != nil {
			t.Fatal(err)
		}
		in.Auth.Bindings[0].Auth.Token = "mutated"
		in.Auth.Bindings[0].Params[mount.ParamName] = "other"
		first, err := s.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		first.Auth.Bindings[0].Params[mount.ParamName] = "from-get"
		again, _ := s.Get(ctx, id)
		if err := s.Put(ctx, id, bag("tok-2")); err != nil {
			t.Fatal(err)
		}
		if err := s.Put(ctx, id, session.Secrets{Auth: session.AuthContext{Drop: []string{"docs"}}}); err != nil {
			t.Fatal(err)
		}
		replaced, _ := s.Get(ctx, id)
		if err := s.Delete(ctx, id); err != nil {
			t.Fatal(err)
		}
		deleted, deletedErr := s.Get(ctx, id)

		if noID == nil || len(unknown.Auth.Bindings) != 0 || unknownErr != nil {
			t.Fatalf("put without id %v, unknown session %+v %v; want an error, then an empty bag", noID, unknown, unknownErr)
		}
		b := again.Auth.Bindings[0]
		if b.Auth.Token != "tok-1" || b.Params[mount.ParamName] != "docs" || !b.Auth.ExpiresAt.Equal(expires) {
			t.Fatalf("get after put %+v; want the bag as put, unchanged by edits to the input or an earlier get", b)
		}
		if replaced.Auth.Bindings[0].Auth.Token != "tok-2" {
			t.Fatalf("after a replace and a drop-only put %+v; want the replacing bag", replaced)
		}
		if len(deleted.Auth.Bindings) != 0 || deletedErr != nil {
			t.Fatalf("after delete %+v %v; want an empty bag", deleted, deletedErr)
		}
	})
}
